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
%% @strong{Idle.}
%% No backup is running.
%%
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
-export([ backup/2
        , begin_backup/2
        , backup_complete/3
        ]).

%% behavior callbacks:
-export([callback_mode/0, init/1, terminate/3, handle_event/4]).

%% internal exports:
-export([start_link/0, child_spec/0]).

-include_lib("snabbkaffe/include/trace.hrl").
-include("classy_internal.hrl").

-record(s_idle, {}).
-record(s_preparing, {}).
-record(s_collecting, {}).
-type state() :: #s_idle{} | #s_preparing{} | #s_collecting{}.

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
        { dir            :: file:filename()                      %% Backup directory
        , tables         :: [{classy_table:tab(), pid()}]        %% All tables involved in the backup
        , from           :: gen_statem:from()                    %% The initiator of the backup
        , pending        :: [classy_table:tab()]                 %% Tables that have not reported in the current phase
        , replies  = []  :: [gen_statem:from()]                  %% Table servers waiting for a reply
        , monitors = #{} :: #{reference() => classy_table:tab()} %%
        , started        :: non_neg_integer()                    %% Monotonic time, in milliseconds
        , reserved = []
        }).
-type d() :: #d{} | undefined.

-define(SERVER, ?MODULE).
-define(timeout, backup_timeout).

%%================================================================================
%% API functions
%%================================================================================

-doc false.
%% Initiate the backup. This function blocks until the backup is done.
-spec backup(file:filename(), [classy_table:tab()]) -> {ok, file:filename()} | {error, _}.
backup(Dir, Tables) ->
  try gen_statem:call(?SERVER, #call_backup{dir = Dir, tables = Tables}, infinity)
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
  {ok, #s_idle{}, undefined, []}.

%% idle
handle_event(enter, _Old, #s_idle{}, _Data) ->
  keep_state_and_data;
handle_event({call, From}, #call_backup{dir = Dir, tables = Tables}, #s_idle{}, _D) ->
  handle_backup(From, Dir, Tables);
%% preparing
handle_event(enter, _Old, #s_preparing{}, D) ->
  enter_preparing(D);
handle_event({call, From}, #call_begin_backup{tab = Tab}, #s_preparing{}, D) ->
  handle_begin_backup(From, Tab, D);
handle_event(state_timeout, ?timeout, #s_preparing{}, D) ->
  abort(D, timeout);
handle_event(info, {'DOWN', MRef, process, _Pid, Reason}, #s_preparing{}, D) ->
  table_down(MRef, Reason, D);
%% collecting
handle_event(enter, _Old, #s_collecting{}, _Data) ->
  keep_state_and_data;
handle_event({call, From}, #call_backup_complete{tab = Tab, result = Result}, #s_collecting{}, D) ->
  handle_backup_complete(From, Tab, Result, D);
handle_event(state_timeout, ?timeout, #s_collecting{}, D) ->
  abort(D, timeout);
handle_event(info, {'DOWN', MRef, process, _Pid, Reason}, #s_collecting{}, D) ->
  table_down(MRef, Reason, D);
%% Backup is running:
handle_event({call, _}, #call_backup{}, _S, _D) ->
  {keep_state_and_data, postpone};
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

handle_backup(From, _, []) ->
  %% Nothing to backup:
  {keep_state_and_data, {reply, From, {error, nothing_to_backup}}};
handle_backup(From, Dir0, Tables0) ->
  Dir = classy_lib:ensure_list(Dir0),
  %% Duplicates are removed, otherwise a table would be asked twice:
  Tables = lists:usort(Tables0),
  maybe
    {ok, TPids} ?= table_pids(Tables),
    ok ?= ensure_dir(Dir),
    Monitors = maps:from_list([monitor_table(Tab, Pid) || {Tab, Pid} <- TPids]),
    D = #d{ dir        = Dir
          , tables     = TPids
          , from       = From
          , pending    = Tables
          , started    = erlang:monotonic_time(millisecond)
          , monitors   = Monitors
          },
    {next_state, #s_preparing{}, D}
  else
    Reply ->
      {keep_state_and_data, {reply, From, Reply}}
  end.

enter_preparing(#d{tables = Tables, dir = Dir}) ->
  ?tp(info, ?classy_backup_started,
      #{ dir    => Dir
       , tables => plain_tables(Tables)
       }),
  _ = [classy_table:begin_backup(Pid, self()) || {_Tab, Pid} <- Tables],
  {keep_state_and_data, [{state_timeout, timeout(), ?timeout}]}.

handle_begin_backup(From, Tab, D) ->
  case take_pending(Tab, From, D) of
    {ok, D1 = #d{pending = []}} ->
      %% All table servers are waiting, so no table is being modified.
      %% Release them: now each of them can dump its data:
      D2 = D1#d{pending = plain_tables(D1#d.tables), replies = []},
      Actions =
        [{state_timeout, timeout(), ?timeout}] ++
        [{reply, R, {ok, D1#d.dir}} || R <- D1#d.replies],
      {next_state, #s_collecting{}, D2, Actions};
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
          #{ dir      => Dir
           , tables   => plain_tables(D1#d.tables)
           , duration => erlang:monotonic_time(millisecond) - D1#d.started
           }),
      reply_all(Replies, ok),
      finish_backup(FromInit, {ok, Dir}, D);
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
      #{ dir     => D#d.dir
       , tables  => D#d.tables
       , pending => D#d.pending
       , reason  => Reason
       }),
  Err = {error, Reason},
  reply_all(Replies, Err),
  finish_backup(From, Err, D).

%% Reply actions are not performed by a `stop' result of a gen_statem
%% callback, so the replies are sent explicitly before the coordinator stops.
-spec finish_backup(gen_statem:from(), term(), d()) -> gen_statem:event_handler_result(state(), d()).
finish_backup(From, Reply, #d{monitors = Monitors}) ->
  gen_statem:reply(From, Reply),
  _ = [demonitor(MRef, [flush]) || MRef := _ <- Monitors],
  {next_state, #s_idle{}, undefined}.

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
  {ok, lists:reverse(Acc)};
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

-spec plain_tables([{classy_table:tab(), pid()}]) -> [classy_table:tab()].
plain_tables(L) ->
  [I || {I, _} <- L].

timeout() ->
  application:get_env(classy, backup_timeout, 30_000).
