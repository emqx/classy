%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-module(classy_backup_coordinator).
-moduledoc false.
%% Coordinator of @erlfn{ref,erlref,classy,backup,2}.
%%
%% It is a temporary process that exists for the duration of one backup.
%%
%% The backup goes through two phases, so that the tables are captured together:
%%
%% @itemize
%% @item
%% @strong{Preparing.}
%% The coordinator checks that the servers of all tables are alive, monitors them,
%% and asks each of them to begin the backup.
%% A table server that received the request reports in and waits
%% until all the other table servers have reported in too.
%%
%% @item
%% @strong{Collecting.}
%% The coordinator releases the waiting table servers and tells them the backup directory.
%% Each table server dumps its data into a WAL file in that directory
%% and reports the completion.
%% It waits again until all the table servers are done.
%%
%% @end itemize
%%
%% When all tables are dumped, the coordinator replies to the table servers
%% and to the initiator of the backup, and stops.
%%
%% If a step fails (a table server is missing, it dies, or a phase times out),
%% the coordinator replies with an error to the table servers that are waiting
%% and to the initiator, and stops.
%% The table servers proceed as usual.

-behavior(gen_statem).

%% API:
-export([ start/0
        , is_active/0
        , backup/3
        , begin_backup/2
        , backup_complete/3
        ]).

%% behavior callbacks:
-export([callback_mode/0, init/1, terminate/3, handle_event/4]).

%% internal exports:
-export([start_link/0, child_spec/0]).

-include_lib("snabbkaffe/include/trace.hrl").
-include("classy_internal.hrl").

-type state() :: wait_init | preparing | collecting.

-record(call_backup,
        { dir :: file:filename()
        , tables :: [classy_table:tab()]
        }).
-record(call_begin_backup, {tab :: classy_table:tab()}).
-record(call_backup_complete,
        { tab :: classy_table:tab()
        , result :: ok | {error, _}
        }).

-record(d,
        { dir            :: file:filename()      %% Backup directory
        , tables         :: [classy_table:tab()] %% All tables of the backup
        , from           :: gen_statem:from()    %% The initiator of the backup
        , pending        :: [classy_table:tab()] %% Tables that have not reported in the current phase
        , replies  = []  :: [gen_statem:from()]  %% Table servers waiting for a reply
        , monitors = #{} :: #{reference() => classy_table:tab()}
        , started        :: non_neg_integer()    %% Monotonic time, in milliseconds
        , reserved = []
        }).
-type d() :: #d{}.

-define(SERVER, ?MODULE).
-define(timeout, backup_timeout).

%%================================================================================
%% API functions
%%================================================================================

-doc false.
-spec start() -> {ok, pid()} | {error, _}.
start() ->
  try classy_sup:ensure_dynamic_child(classy_backup_coordinator:child_spec()) of
    {ok, Pid} ->
      {ok, Pid};
    {error, _} = Err ->
      Err
  catch
    exit:_ ->
      %% The dynamic supervisor is not running: the classy system is not started
      {error, backup_coordinator_unavailable}
  end.

-doc false.
-spec is_active() -> boolean().
is_active() ->
  is_pid(whereis(?SERVER)).

-doc false.
%% Initiate the backup. This function blocks until the backup is done.
-spec backup(pid(), file:filename(), [classy_table:tab()]) -> {ok, file:filename()} | {error, _}.
backup(Coordinator, Dir, Tables) ->
  try gen_statem:call(Coordinator, #call_backup{dir = Dir, tables = Tables}, infinity)
  catch
    exit:{Reason,_} ->
      {error, {aborted, Reason}};
    EC:Err:Stack ->
      {error, {EC, Err, Stack}}
  end.

%% Called by a table server that received @erlfn{ref,erlref,classy_table,begin_backup,2}.
%%
%% The call returns when all table servers of the backup have reported in.
%% Then the table server can dump its data into the returned directory.
%%
%% NOTE: This function catches all exceptions.
-spec begin_backup(pid(), classy_table:tab()) -> {ok, file:filename()} | {error, _}.
begin_backup(Coordinator, Tab) ->
  try gen_statem:call(Coordinator, #call_begin_backup{tab = Tab}, infinity)
  catch
    exit:{_, _} ->
      {error, aborted};
    EC:Err:Stack ->
      {error, {EC, Err, Stack}}
  end.

%% Called by a table server that dumped its data, or that failed to do it.
%%
%% The call returns when all table servers of the backup are done.
%%
%% NOTE: This function catches all exceptions.
-spec backup_complete(pid(), classy_table:tab(), ok | {error, _}) -> ok | {error, _}.
backup_complete(Coordinator, Tab, Result) ->
  try
    gen_statem:call(Coordinator, #call_backup_complete{tab = Tab, result = Result}, infinity)
  catch
    exit:{_, _} ->
      {error, aborted};
    EC:Err:Stack ->
      {error, {EC, Err, Stack}}
  end.

%%================================================================================
%% Internal exports
%%================================================================================

-doc false.
-spec start_link() -> gen_statem:start_ret().
start_link() ->
  gen_statem:start_link({local, ?SERVER}, ?MODULE, [], []).

-doc """
Child spec of the coordinator.

The coordinator is a temporary worker: it is started by the first backup,
and it is not restarted when it stops.
It is not significant: even if it crashed, it must not take down the supervisor
that it shares with the processes that classy needs to keep running.
""".
-spec child_spec() -> supervisor:child_spec().
child_spec() ->
  #{ id          => ?SERVER
   , start       => {?MODULE, start_link, []}
   , restart     => temporary
   , significant => false
   , shutdown    => 5_000
   , type        => worker
   }.

%%================================================================================
%% Behavior callbacks
%%================================================================================

callback_mode() ->
  [handle_event_function, state_enter].

init([]) ->
  %% The initiator spawns the coordinator before it calls it:
  {ok, wait_init, undefined, [{state_timeout, init_timeout(), ?timeout}]}.

%% wait_init
handle_event(enter, _Old, wait_init, _Data) ->
  keep_state_and_data;
handle_event({call, From}, #call_backup{dir = Dir, tables = Tables}, wait_init, undefined) ->
  handle_init(From, Dir, Tables);
handle_event(state_timeout, ?timeout, wait_init, _Data) ->
  %% The initiator did not start the backup, e.g. it died right after
  %% spawning the coordinator:
  {stop, normal};
%% preparing
handle_event(enter, _Old, preparing, #d{tables = [], from = From, dir = Dir}) ->
  %% Nothing to back up:
  reply_and_stop(From, {ok, Dir});
handle_event(enter, _Old, preparing, D) ->
  enter_preparing(D);
handle_event({call, From}, #call_begin_backup{tab = Tab}, preparing, D) ->
  handle_begin_backup(From, Tab, D);
handle_event(state_timeout, ?timeout, preparing, D) ->
  abort(D, timeout);
handle_event(info, {'DOWN', MRef, process, _Pid, Reason}, preparing, D) ->
  table_down(MRef, Reason, D);
%% collecting
handle_event(enter, _Old, collecting, _Data) ->
  keep_state_and_data;
handle_event({call, From}, #call_backup_complete{tab = Tab, result = Result}, collecting, D) ->
  handle_backup_complete(From, Tab, Result, D);
handle_event(state_timeout, ?timeout, collecting, D) ->
  abort(D, timeout);
handle_event(info, {'DOWN', MRef, process, _Pid, Reason}, collecting, D) ->
  table_down(MRef, Reason, D);
%% common
handle_event({call, From}, Call, State, _Data) ->
  ?tp(warning, ?classy_unknown_event,
      #{ call   => Call
       , from   => From
       , state  => State
       , server => ?MODULE
       }),
  Reply = {error, {unexpected_call, State, Call}},
  {keep_state_and_data, {reply, From, Reply}};
handle_event(EventType, Event, State, _Data) ->
  ?tp(warning, ?classy_unknown_event,
      #{ EventType => Event
       , state     => State
       , server    => ?MODULE
       }),
  keep_state_and_data.

terminate(Reason, State, _Data) ->
  classy_lib:is_normal_exit(Reason) orelse
    ?tp(warning, ?classy_abnormal_exit,
        #{ server => ?MODULE
         , reason => Reason
         , state  => State
         }),
  ok.

%%================================================================================
%% Internal functions
%%================================================================================

handle_init(From, Dir0, Tables0) ->
  Dir = classy_lib:ensure_list(Dir0),
  %% Duplicates are removed, otherwise a table would be asked twice:
  Tables = lists:usort(Tables0),
  case ensure_dir(Dir) of
    ok ->
      D = #d{ dir = Dir
            , tables = Tables
            , from = From
            , pending = Tables
            , started = erlang:monotonic_time(millisecond)
            },
      {next_state, preparing, D};
    {error, _} = Err ->
      reply_and_stop(From, Err)
  end.

enter_preparing(#d{tables = Tables, dir = Dir} = D) ->
  case table_pids(Tables) of
    {ok, TPids} ->
      Monitors = maps:from_list([monitor_table(Tab, Pid) || {Tab, Pid} <- TPids]),
      _ = [classy_table:begin_backup(Pid, self()) || {_Tab, Pid} <- TPids],
      ?tp(info, ?classy_backup_coord_started, #{ dir => Dir, tables => Tables }),
      {keep_state, D#d{monitors = Monitors}, [{state_timeout, timeout(), ?timeout}]};
    {error, Reason} ->
      %% No table server has been asked to do anything yet:
      abort(D, Reason)
  end.

handle_begin_backup(From, Tab, D) ->
  case take_pending(Tab, From, D) of
    {ok, D1 = #d{pending = []}} ->
      %% All table servers are waiting, so no table is being modified.
      %% Release them: now each of them can dump its data:
      D2 = D1#d{pending = D1#d.tables, replies = []},
      Actions =
        [ {reply, R, {ok, D1#d.dir}} || R <- D1#d.replies ]
        ++ [{state_timeout, timeout(), ?timeout}],
      {next_state, collecting, D2, Actions};
    {ok, D1} ->
      {keep_state, D1};
    false ->
      %% The table is not a part of the backup, or it has reported in already:
      {keep_state_and_data, {reply, From, {error, not_pending}}}
  end.

handle_backup_complete(From, Tab, ok, D) ->
  case take_pending(Tab, From, D) of
    {ok, D1 = #d{pending = [], replies = Replies, from = FromInit, dir = Dir}} ->
      ?tp(info, ?classy_backup_coord_complete,
          #{ dir => Dir
           , tables => D1#d.tables
           , duration => erlang:monotonic_time(millisecond) - D1#d.started
           }),
      reply_all(Replies, ok),
      gen_statem:reply(FromInit, {ok, Dir}),
      {stop, normal};
    {ok, D1} ->
      {keep_state, D1};
    false ->
      {keep_state_and_data, {reply, From, {error, not_pending}}}
  end;
handle_backup_complete(From, _Tab, {error, Reason}, #d{replies = Replies} = D) ->
  %% Unlike the other table servers, this one is not waiting for all the
  %% tables to be dumped. It has to be released too. The reason already
  %% names the table:
  abort(D#d{replies = [From | Replies]}, Reason).

%% Reply with the error to the table servers that are waiting and to the
%% initiator, and stop. The table servers proceed as usual.
-spec abort(d(), _Reason) -> gen_statem:event_handler_result(state(), d()).
abort(D = #d{replies = Replies, from = From}, Reason) ->
  ?tp(warning, ?classy_backup_coord_aborted,
      #{ dir => D#d.dir
       , tables => D#d.tables
       , pending => D#d.pending
       , reason => Reason
       }),
  Err = {error, Reason},
  reply_all(Replies, Err),
  reply_and_stop(From, Err).

%% Reply actions are not performed by a `stop' result of a gen_statem
%% callback, so the replies are sent explicitly before the coordinator stops.
-spec reply_and_stop(gen_statem:from(), term()) -> gen_statem:event_handler_result(state(), d()).
reply_and_stop(From, Reply) ->
  gen_statem:reply(From, Reply),
  {stop, normal}.

-spec reply_all([gen_statem:from()], term()) -> ok.
reply_all(Replies, Reply) ->
  [gen_statem:reply(From, Reply) || From <- Replies],
  ok.

-spec table_down(reference(), term(), d()) -> gen_statem:event_handler_result(state(), d()).
table_down(MRef, Reason, D = #d{monitors = Monitors}) ->
  case maps:take(MRef, Monitors) of
    {Tab, Monitors1} ->
      abort(D#d{monitors = Monitors1}, {table_down, Tab, Reason});
    error ->
      keep_state_and_data
  end.

%% Remove the table from the list of the tables that have not reported in
%% yet, and add the caller to the list of the table servers that wait for a reply.
-spec take_pending(classy_table:tab(), gen_statem:from(), d()) -> {ok, d()} | false.
take_pending(Tab, From, D = #d{pending = Pending, replies = Replies}) ->
  case lists:member(Tab, Pending) of
    true ->
      {ok, D#d{ pending = Pending -- [Tab]
              , replies = [From | Replies]
              }};
    false ->
      false
  end.

-spec monitor_table(classy_table:tab(), pid()) -> {reference(), classy_table:tab()}.
monitor_table(Tab, Pid) ->
  {erlang:monitor(process, Pid), Tab}.

-spec table_pids([classy_table:tab()]) -> {ok, [{classy_table:tab(), pid()}]} | {error, _}.
table_pids(Tables) ->
  table_pids(Tables, []).

table_pids([], Acc) ->
  {ok, Acc};
table_pids([Tab | Rest], Acc) ->
  case classy_table:whereis(Tab) of
    Pid when is_pid(Pid) ->
      table_pids(Rest, [{Tab, Pid} | Acc]);
    undefined ->
      {error, {noproc, Tab}}
  end.

-spec ensure_dir(file:filename()) -> ok | {error, _}.
ensure_dir(Dir) ->
  case filelib:ensure_path(Dir) of
    ok ->
      ok;
    {error, Reason} ->
      {error, {cannot_create_backup_dir, Dir, Reason}}
  end.

timeout() ->
  application:get_env(classy, backup_timeout, 30_000).

init_timeout() ->
  application:get_env(classy, backup_init_timeout, 5_000).
