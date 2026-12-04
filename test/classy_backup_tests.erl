%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-module(classy_backup_tests).

-export([setup/1, setup/2, cleanup/1]).

%% NOTE: do not include `classy_test_macros.hrl' here. It pulls in
%% `proper.hrl', whose parse transforms remove every function that is not
%% reachable from a property, and that includes the eunit testcases.
-include_lib("eunit/include/eunit.hrl").
-include_lib("snabbkaffe/include/snabbkaffe.hrl").
-include("classy_internal.hrl").

-define(assertSameSet(Exp, Got), ?assertEqual(lists:sort(Exp), lists:sort(Got))).

-define(TIMEOUT, 300).
-define(LONG_TIMEOUT, 10_000).

-record(cleanup,
        { dirs :: [file:filename()]
        , apps :: [atom()]
        , sups :: [pid()]
        }).

%%================================================================================
%% Tests
%%================================================================================

%% The backup contains all records of all tables, including the dirty ones.
%% The tables are usable after the backup, and the coordinator is gone.
backup_test() ->
  Clean = setup(?FUNCTION_NAME),
  [T1, T2] = tables(?FUNCTION_NAME),
  Dir = backup_dir(?FUNCTION_NAME),
  ?check_trace(
     try
       ?assertEqual(ok, classy_table:open(T1, #{})),
       ?assertEqual(ok, classy_table:open(T2, #{})),
       ?assertEqual(ok, classy_table:write(T1, a, 1)),
       ?assertEqual(ok, classy_table:dirty_write(T1, b, 2)),
       ?assertEqual(ok, classy_table:write(T2, x, "ex")),
       ?assertEqual(ok, classy_table:delete(T2, x)),
       ?assertEqual(ok, classy_table:dirty_write(T2, y, "why")),
       ?assertEqual({ok, Dir}, classy:backup(Dir, [T2, T1])),
       ?assertMatch([{v, 1} | _], wal(Dir, T1)),
       ?assertMatch(
          [{v, 1}, {f, 0, 0}, {w, K1, V1}, {w, K2, V2}, {f, 1, 0}] when
              (K1 =:= a andalso V1 =:= 1 andalso K2 =:= b andalso V2 =:= 2) orelse
              (K1 =:= b andalso V1 =:= 2 andalso K2 =:= a andalso V2 =:= 1),
          wal(Dir, T1)),
       ?assertMatch(
          [{v, 1}, {f, 0, 0}, {w, y, "why"}, {f, 1, 0}],
          wal(Dir, T2)),
       assert_coordinator_stopped(),
       ?assertEqual(ok, classy_table:write(T1, c, 3)),
       ?assertEqual([3], classy_table:lookup(T1, c))
     after
       cleanup(Clean)
     end,
     [ fun classy_ct:no_unexpected_events/1
     , fun(Trace) ->
           ?assertMatch([#{dir := Dir, tables := [T1, T2]}], ?of_kind([?classy_backup_coord_started], Trace)),
           ?assertMatch([#{dir := Dir, tables := [T1, T2]}], ?of_kind([?classy_backup_coord_complete], Trace))
       end
     ]).

%% A backup file has the format of the table's WAL: the table can be
%% restored from it.
backup_restore_test() ->
  Clean = setup(?FUNCTION_NAME),
  [T | _] = tables(?FUNCTION_NAME),
  Dir = backup_dir(?FUNCTION_NAME),
  try
    ?assertEqual(ok, classy_table:open(T, #{})),
    ?assertEqual(ok, classy_table:write(T, k1, v1)),
    ?assertEqual(ok, classy_table:dirty_write(T, k2, v2)),
    ?assertEqual({ok, Dir}, classy:backup(Dir, [T])),
    ?assertEqual(ok, classy_table:stop(T, infinity)),
    {ok, DataDir} = application:get_env(classy, table_dir),
    File = atom_to_list(T),
    {ok, _} = file:copy(filename:join(Dir, File), filename:join(DataDir, File)),
    ?assertEqual(ok, classy_table:open(T, #{})),
    ?assertEqual([v1], classy_table:lookup(T, k1)),
    ?assertEqual([v2], classy_table:lookup(T, k2))
  after
    cleanup(Clean)
  end.

%% Duplicates in the list of tables are ignored.
backup_duplicates_test() ->
  Clean = setup(?FUNCTION_NAME),
  [T1, T2] = tables(?FUNCTION_NAME),
  Dir = backup_dir(?FUNCTION_NAME),
  try
    ?assertEqual(ok, classy_table:open(T1, #{})),
    ?assertEqual(ok, classy_table:open(T2, #{})),
    ?assertEqual({ok, Dir}, classy:backup(Dir, [T1, T1, T2])),
    %% Both tables were dumped exactly once:
    ?assertMatch(
       [{v, 1}, {f, 0, 0}, {f, 1, 0}],
       wal(Dir, T1)),
    ?assertMatch(
       [{v, 1}, {f, 0, 0}, {f, 1, 0}],
       wal(Dir, T2)),
    assert_coordinator_stopped()
  after
    cleanup(Clean)
  end.

%% An empty list of tables is a valid, trivial backup.
backup_no_tables_test() ->
  Clean = setup(?FUNCTION_NAME),
  Dir = backup_dir(?FUNCTION_NAME),
  try
    ?assertEqual({ok, Dir}, classy:backup(Dir, [])),
    ?assert(filelib:is_dir(Dir)),
    assert_coordinator_stopped()
  after
    cleanup(Clean)
  end.

%% Arguments of a wrong type are rejected. The coordinator is not even started
%% for them: it could only report them by crashing.
backup_badarg_test() ->
  Clean = setup(?FUNCTION_NAME),
  Dir = backup_dir(?FUNCTION_NAME),
  ?check_trace(
     try
       ?assertEqual({error, {badarg, [Dir, not_a_list]}}, classy:backup(Dir, not_a_list)),
       ?assertEqual({error, {badarg, [an_atom, [t]]}}, classy:backup(an_atom, [t])),
       ?assertEqual(undefined, whereis(classy_backup_coordinator)),
       ?assertNot(filelib:is_dir(Dir))
     after
       cleanup(Clean)
     end,
     [ fun classy_ct:no_unexpected_events/1
     , fun(Trace) -> ?assertMatch([], ?of_kind([?classy_backup_coord_started], Trace)) end
     ]).

%% A table without a server aborts the backup before any table is touched.
backup_missing_table_test() ->
  Clean = setup(?FUNCTION_NAME),
  [T | _] = tables(?FUNCTION_NAME),
  Missing = list_to_atom(atom_to_list(?FUNCTION_NAME) ++ "_missing"),
  Dir = backup_dir(?FUNCTION_NAME),
  ?check_trace(
     try
       ?assertEqual(ok, classy_table:open(T, #{})),
       ?assertEqual(ok, classy_table:write(T, a, 1)),
       ?assertEqual({error, {noproc, Missing}}, classy:backup(Dir, [T, Missing])),
       assert_coordinator_stopped(),
       ?assertEqual(ok, classy_table:write(T, b, 2)),
       ?assertEqual([2], classy_table:lookup(T, b))
     after
       cleanup(Clean)
     end,
     [ fun classy_ct:no_unexpected_events/1
     , fun(Trace) -> ?assertMatch([#{reason := {noproc, Missing}}], ?of_kind([?classy_backup_coord_aborted], Trace)) end
     ]).

%% The backup directory cannot be created: the backup is refused before any
%% table is touched.
backup_bad_dir_test() ->
  Clean = setup(?FUNCTION_NAME),
  [T | _] = tables(?FUNCTION_NAME),
  NotADir = filename:join(data_dir(?FUNCTION_NAME), "file"),
  Dir = filename:join(NotADir, "backup"),
  try
    ok = file:write_file(NotADir, <<"I am a file">>),
    ?assertEqual(ok, classy_table:open(T, #{})),
    ?assertMatch({error, {cannot_create_backup_dir, Dir, _}}, classy:backup(Dir, [T])),
    assert_coordinator_stopped(),
    ?assertEqual(ok, classy_table:write(T, a, 1))
  after
    cleanup(Clean)
  end.

%% classy is not running: the coordinator cannot be started.
backup_not_running_test() ->
  Clean = setup(?FUNCTION_NAME, false),
  [T | _] = tables(?FUNCTION_NAME),
  Dir = backup_dir(?FUNCTION_NAME),
  try
    ?assertEqual(ok, classy_table:open(T, #{})),
    ?assertEqual({error, backup_coordinator_unavailable}, classy:backup(Dir, [T])),
    ?assertEqual(ok, classy_table:write(T, a, 1))
  after
    cleanup(Clean)
  end.

%% While the tables are held by the backup, their mutations wait. The backup
%% does not contain the modifications that came after it began.
backup_blocks_writes_test() ->
  Clean = setup(?FUNCTION_NAME),
  [T1, T2] = tables(?FUNCTION_NAME),
  Dir = backup_dir(?FUNCTION_NAME),
  ?check_trace(
     try
       ok = application:set_env(classy, backup_timeout, ?LONG_TIMEOUT),
       ?assertEqual(ok, classy_table:open(T1, #{})),
       ?assertEqual(ok, classy_table:open(T2, #{})),
       ?assertEqual(ok, classy_table:write(T1, before, 1)),
       %% T2 is suspended: it never reports in, so the backup stays in the
       %% preparing phase, with T1 waiting:
       Pid2 = classy_table:whereis(T2),
       ok = sys:suspend(Pid2),
       TestSelf = self(),
       spawn(fun() -> TestSelf ! {backup, classy:backup(Dir, [T1, T2])} end),
       {ok, Sub} = snabbkaffe:subscribe(?match_event(#{?snk_kind := ?classy_backup_coord_started}), 3_000),
       {ok, _} = snabbkaffe:receive_events(Sub),
       spawn(fun() -> TestSelf ! {written, classy_table:write(T1, later, 2)} end),
       receive
         {written, _} = Unexpected -> error({write_went_through, Unexpected})
       after 200 ->
           ok
       end,
       %% Lookups are not blocked:
       ?assertEqual([1], classy_table:lookup(T1, before)),
       ok = sys:resume(Pid2),
       receive
         {backup, Result} -> ?assertEqual({ok, Dir}, Result)
       after 2_000 -> error(backup_did_not_finish)
       end,
       receive
         {written, ok} -> ok
       after 2_000 -> error(write_did_not_finish)
       end,
       ?assertMatch(
          [{v, 1}, {f, 0, 0}, {w, before, 1}, {f, 1, 0}],
          wal(Dir, T1)),
       ?assertEqual([2], classy_table:lookup(T1, later)),
       assert_coordinator_stopped()
     after
       cleanup(Clean)
     end,
     [ fun classy_ct:no_unexpected_events/1
     , fun(Trace) -> ?assertMatch([_], ?of_kind([?classy_backup_coord_complete], Trace)) end
     ]).

%% A table server that does not report in makes the preparing phase time
%% out. The other tables are released, and the stuck table proceeds when it
%% gets to the stale request.
backup_prepare_timeout_test() ->
  Clean = setup(?FUNCTION_NAME),
  [T1, T2] = tables(?FUNCTION_NAME),
  Dir = backup_dir(?FUNCTION_NAME),
  ?check_trace(
     try
       ?assertEqual(ok, classy_table:open(T1, #{})),
       ?assertEqual(ok, classy_table:open(T2, #{})),
       Pid2 = classy_table:whereis(T2),
       ok = sys:suspend(Pid2),
       ?assertEqual({error, timeout}, classy:backup(Dir, [T1, T2])),
       assert_coordinator_stopped(),
       ?assertEqual(ok, classy_table:write(T1, a, 1)),
       ?assertEqual([1], classy_table:lookup(T1, a)),
       %% T2 gets the request of the aborted backup. The coordinator is gone:
       ok = sys:resume(Pid2),
       ?assertEqual(ok, classy_table:write(T2, b, 2)),
       ?assertEqual([2], classy_table:lookup(T2, b))
     after
       cleanup(Clean)
     end,
     [ fun classy_ct:no_unexpected_events/1
     , fun(Trace) ->
           ?assertMatch(
              [ #{table := T2, reason := {error, aborted}}
              , #{table := T1, reason := {error, timeout}}
              ],
              lists:sort(?of_kind([?classy_backup_table_aborted], Trace)))
       end
     ]).

%% A table server dies while the backup is in progress: the backup is
%% aborted, and the other tables are released.
backup_table_down_test() ->
  Clean = setup(?FUNCTION_NAME),
  [T1, T2] = tables(?FUNCTION_NAME),
  Dir = backup_dir(?FUNCTION_NAME),
  ?check_trace(
     try
       ?assertEqual(ok, classy_table:open(T1, #{})),
       ?assertEqual(ok, classy_table:open(T2, #{})),
       Pid2 = classy_table:whereis(T2),
       TestSelf = self(),
       {ok, Sub} = snabbkaffe:subscribe(?match_event(#{?snk_kind := ?classy_backup_coord_started}), 3_000),
       spawn(fun() -> TestSelf ! {backup, classy:backup(Dir, [T1, T2])} end),
       {ok, _} = snabbkaffe:receive_events(Sub),
       exit(Pid2, kill),
       receive
         {backup, Result} -> ?assertMatch({error, {table_down, T2, killed}}, Result)
       after 2_000 -> error(backup_did_not_finish)
       end,
       assert_coordinator_stopped(),
       ?assertEqual(ok, classy_table:write(T1, a, 1)),
       %% The supervisor has restarted the table:
       ?retry(10, 10, ?assertEqual(ok, classy_table:is_ready(T2, 2_000))),
       ?assertEqual(ok, classy_table:write(T2, b, 2))
     after
       cleanup(Clean)
     end,
     [ fun(Trace) ->
           %% The killed table server cannot report anything, since `kill'
           %% cannot be trapped. So nothing at all may have gone wrong by
           %% itself, in particular neither the coordinator nor the other
           %% table server:
           ?assertMatch([], ?of_kind([?classy_unknown_event, ?classy_abnormal_exit], Trace)),
           ?assertMatch([#{reason := {table_down, T2, killed}}],
                        ?of_kind([?classy_backup_coord_aborted], Trace))
       end
     ]).

%% The coordinator is killed while a backup is in progress. Its death
%% releases the table servers.
backup_coordinator_killed_test() ->
  Clean = setup(?FUNCTION_NAME),
  [T1, T2] = tables(?FUNCTION_NAME),
  Dir = backup_dir(?FUNCTION_NAME),
  ?check_trace(
     try
       ?assertEqual(ok, classy_table:open(T1, #{})),
       ?assertEqual(ok, classy_table:open(T2, #{})),
       ?assertEqual(ok, classy_table:write(T1, a, 1)),
       %% T2 is suspended, so the first coordinator stays in the preparing
       %% phase for as long as it lives:
       Pid2 = classy_table:whereis(T2),
       ok = sys:suspend(Pid2),
       TestSelf = self(),
       spawn(fun() -> TestSelf ! {backup, classy:backup(Dir, [T1, T2])} end),
       {ok, Sub} = snabbkaffe:subscribe(?match_event(#{?snk_kind := ?classy_backup_coord_started}), 3_000),
       {ok, _} = snabbkaffe:receive_events(Sub),
       Coordinator = whereis(classy_backup_coordinator),
       exit(Coordinator, kill),
       ok = sys:resume(Pid2),
       receive
         {backup, Result} -> ?assertEqual({error, {aborted, killed}}, Result)
       after 2_000 -> error(backup_did_not_finish)
       end,
       assert_coordinator_stopped(),
       %% The tables should get unblocked:
       ?assertEqual(ok, classy_table:write(T2, b, 2)),
       %% Next backup should succeed:
       ?assertEqual({ok, Dir}, classy:backup(Dir, [T1, T2])),
       assert_coordinator_stopped(),
       ?assertMatch(
          [{v, 1}, {f, 0, 0}, {w, a, 1}, {f, 1, 0}],
          wal(Dir, T1)),
       ?assertMatch(
          [{v, 1}, {f, 0, 0}, {w, b, 2}, {f, 1, 0}],
          wal(Dir, T2))
     after
       cleanup(Clean)
     end,
     [ fun(Trace) ->
           %% Nothing went wrong by itself. The killed coordinator cannot
           %% report anything, since `kill' cannot be trapped:
           ?assertMatch([], ?of_kind([?classy_unknown_event, ?classy_abnormal_exit], Trace)),
           %% Three coordinators ran a backup: the killed one, the one that
           %% the retry started, and the one of the last backup. The last two
           %% completed it:
           ?assertMatch([_, _], ?of_kind([?classy_backup_coord_started], Trace))
       end
     ]).

%% A table server fails to dump its table: the backup is aborted, and all
%% the tables are released.
backup_dump_failed_test() ->
  Clean = setup(?FUNCTION_NAME),
  [T1, T2] = tables(?FUNCTION_NAME),
  Dir = backup_dir(?FUNCTION_NAME),
  ?check_trace(
     try
       ?assertEqual(ok, classy_table:open(T1, #{})),
       ?assertEqual(ok, classy_table:open(T2, #{})),
       %% A directory in the place where the backup of T2 has to be written:
       ok = filelib:ensure_path(filename:join(Dir, atom_to_list(T2))),
       ?assertMatch(
          {error, {cannot_delete_old_backup, _, _}},
          classy:backup(Dir, [T1, T2])),
       assert_coordinator_stopped(),
       ?assertEqual(ok, classy_table:write(T1, a, 1)),
       %% The write waited for the dump of T1, so the dump is over. Its file
       %% is left behind: a failed backup does not clean up.
       ?assertMatch(
          [{v, 1}, {f, 0, 0}, {f, 1, 0}],
          wal(Dir, T1)),
       ?assertEqual(ok, classy_table:write(T2, b, 2)),
       ?assertEqual([1], classy_table:lookup(T1, a)),
       ?assertEqual([2], classy_table:lookup(T2, b))
     after
       cleanup(Clean)
     end,
     [ fun(Trace) ->
           ?assertMatch([], ?of_kind([?classy_table_anomaly], Trace)),
           ?assertMatch([], ?of_kind([?classy_unknown_event, ?classy_abnormal_exit], Trace)),
           ?assertMatch([#{reason := {cannot_delete_old_backup, _, _}}],
                        ?of_kind([?classy_backup_coord_aborted], Trace))
       end
     ]).

%% Only one backup can run at a time. A new backup starts a new coordinator
%% once the previous one is finished.
backup_in_progress_test() ->
  Clean = setup(?FUNCTION_NAME),
  [T1, T2] = tables(?FUNCTION_NAME),
  Dir = backup_dir(?FUNCTION_NAME),
  Dir2 = backup_dir(?FUNCTION_NAME) ++ "_2",
  ?check_trace(
     try
       ok = application:set_env(classy, backup_timeout, ?LONG_TIMEOUT),
       ?assertEqual(ok, classy_table:open(T1, #{})),
       ?assertEqual(ok, classy_table:open(T2, #{})),
       Pid2 = classy_table:whereis(T2),
       ok = sys:suspend(Pid2),
       TestSelf = self(),
       spawn(fun() -> TestSelf ! {backup, classy:backup(Dir, [T1, T2])} end),
       {ok, Sub} = snabbkaffe:subscribe(?match_event(#{?snk_kind := ?classy_backup_coord_started}), 3_000),
       {ok, _} = snabbkaffe:receive_events(Sub),
       ?assertEqual({error, backup_is_already_in_progress}, classy:backup(Dir2, [T1])),
       ok = sys:resume(Pid2),
       receive
         {backup, Result} -> ?assertEqual({ok, Dir}, Result)
       after 2_000 -> error(backup_did_not_finish)
       end,
       assert_coordinator_stopped(),
       %% The coordinator is temporary. It is started again by the next backup:
       ?assertEqual({ok, Dir2}, classy:backup(Dir2, [T1])),
       assert_coordinator_stopped()
     after
       cleanup(Clean#cleanup{dirs = [Dir2 | Clean#cleanup.dirs]})
     end,
     [ fun classy_ct:no_unexpected_events/1
     , fun(Trace) -> ?assertMatch([_, _], ?of_kind([?classy_backup_coord_complete], Trace)) end
     ]).

%% The coordinator that was never asked to make a backup does not linger.
backup_coordinator_init_timeout_test() ->
  Clean = setup(?FUNCTION_NAME),
  try
    {ok, Pid} = classy_sup:ensure_dynamic_child(classy_backup_coordinator:child_spec()),
    MRef = erlang:monitor(process, Pid),
    receive
      {'DOWN', MRef, process, Pid, normal} -> ok
    after 3_000 -> error(coordinator_did_not_stop)
    end,
    assert_coordinator_stopped()
  after
    cleanup(Clean)
  end.

%%================================================================================
%% Fixtures
%%================================================================================

setup(TC) ->
  setup(TC, true).

%% `WithCoordinatorSup' is false to test the case when the classy system is
%% not running.
setup(TC, WithCoordinatorSup) ->
  DataDir = data_dir(TC),
  BackupDir = backup_dir(TC),
  application:set_env(classy, table_dir, DataDir),
  application:set_env(classy, table_batch_size, 2),
  application:set_env(classy, backup_timeout, ?TIMEOUT),
  application:set_env(classy, backup_init_timeout, ?TIMEOUT),
  ok = filelib:ensure_path(DataDir),
  {ok, Apps1} = application:ensure_all_started(gproc),
  {ok, Apps2} = application:ensure_all_started(optvar),
  {ok, TableSup} = classy_sup:start_link_table_sup(),
  %% The dynamic supervisor starts the node monitor, and the node monitor
  %% registers classy hooks. Normally the hook table is created by the
  %% classy application, that isn't started here:
  ok = case WithCoordinatorSup of
        true -> classy_hook:init();
        false -> ok
      end,
  {ok, DynSup} = case WithCoordinatorSup of
                   true -> classy_sup:start_link_dynamic_sup();
                   false -> {ok, undefined}
                 end,
  #cleanup{ dirs = [DataDir, BackupDir]
          , apps = Apps2 ++ Apps1
          , sups = [DynSup, TableSup] -- [undefined]
          }.

cleanup(#cleanup{dirs = Dirs, apps = Apps, sups = Sups}) ->
  %% Stop the tables before the rest. A supervisor that survives would
  %% collide with the next test that starts it, so it must not be ignored:
  [ok = classy_lib:sync_stop_proc(Sup, shutdown, 2_000) || Sup <- Sups],
  ets:whereis(classy_hook) =/= undefined andalso ets:delete(classy_hook),
  [application:unset_env(classy, Key)
   || Key <- [table_dir, table_batch_size, backup_timeout, backup_init_timeout]],
  [application:stop(A) || A <- lists:reverse(Apps)],
  [file:del_dir_r(Dir) || Dir <- Dirs],
  ok.

%%================================================================================
%% Internal functions
%%================================================================================

%% The coordinator replies first and terminates right after it, so the caller
%% of `classy:backup/2' can return before the coordinator is gone.
assert_coordinator_stopped() ->
  assert_coordinator_stopped(100).

assert_coordinator_stopped(0) ->
  ?assertEqual(undefined, whereis(classy_backup_coordinator));
assert_coordinator_stopped(N) ->
  case whereis(classy_backup_coordinator) of
    undefined -> ok;
    _ -> timer:sleep(10), assert_coordinator_stopped(N - 1)
  end.

tables(TC) ->
  L = atom_to_list(TC),
  [list_to_atom(L ++ "_1"), list_to_atom(L ++ "_2")].

data_dir(TC) ->
  filename:join("_build/test_data", atom_to_list(TC)).

backup_dir(TC) ->
  filename:join("_build/test_data", atom_to_list(TC) ++ "_backup").

wal(Dir, Tab) ->
  {ok, L} = classy_table:dump_wal(Dir, Tab),
  L.
