%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-module(classy_SUITE).

-compile(nowarn_export_all).
-compile(export_all).

-define(ON(SITE, BODY),
        familiar:call(
          {get_cluster(), SITE},
          fun() ->
              BODY
          end)).

-include_lib("snabbkaffe/include/snabbkaffe.hrl").
-include("src/classy_internal.hrl").
-include("classy_test_macros.hrl").

-import(classy_ct,
        [ create_start_site/2
        , create_start_site/3
        , stop_site/1
        , restart_site/1
        , get_cluster/0
        ]).

-define(timetrap, 60_000).

%% Value that the hooks of `t_130_hello_custom_data' try to put in the hello
%% message in place of the mandatory entries:
-define(OVERRIDE, <<"this value must never appear in the hello message">>).

-define(INVALID_KEY, "the key must be an atom").

%%================================================================================
%% Tests
%%================================================================================

t_010_cluster(_) ->
  ?check_trace(
     #{timetrap => ?timetrap},
     begin
       %% Create site and ensure that this operation is idempotent:
       {ok, S1} = familiar:create_site(get_cluster(), <<"foo">>),
       %% Check that error message is legible when calling a stopped site:
       ?assertError(
          {site_is_not_running, S1},
          familiar:call(S1,
                        fun() ->
                            ok
                        end)),
       %% Start site:
       ?assertEqual(
          {ok, 'foo@127.22.0.0'},
          familiar:start_site(S1)),
       ?assertMatch({error, already_started}, familiar:start_site(S1)),
       %% Test calls and log forwarding:
       ?assertEqual(
          'foo@127.22.0.0',
          familiar:call(S1, erlang, node, [])),
       ?assertMatch(
          ok,
          familiar:call(S1,
                        fun() ->
                            ?tp(test_msg_from_foo, #{})
                        end)),
       ?block_until(#{?snk_kind := test_msg_from_foo}),
       %% Test stopping idempotency:
       ?assertMatch(ok, familiar:stop_site(S1)),
       ?assertMatch(ok, familiar:stop_site(S1))
     end,
     [ fun classy_ct:no_unexpected_events/1
     , fun events_on_all_sites/1
     ]).

%% This testcase verifies happy case of joining one node to another:
t_020_join(_) ->
  S1 = <<"s1">>,
  S2 = <<"s2">>,
  ?check_trace(
     #{timetrap => ?timetrap},
     begin
       N1 = create_start_site(S1, #{}),
       N2 = create_start_site(S2, #{}),
       #{ site := S1
        , cluster := Cluster1
        } = ?ON(S1, classy_node:hello()),
       #{ site := S2
        , cluster := Cluster2
        } = ?ON(S2, classy_node:hello()),
       %% Verify classy_membership:status:
       ?assertMatch(undefined, ?ON(S1, classy_membership:status(Cluster1, S1, S2))),
       ?assertMatch(undefined, ?ON(S2, classy_membership:status(Cluster2, S2, S1))),
       %%
       RuntimeData = #{ nodes => [N1, N2]
                      , sites => [S1, S2]
                      , clusters => [Cluster1, Cluster2]
                      },
       %% Verify status of the nodes in the singleton mode. Both
       %% should belong to the cluster consisting of a single site,
       %% cluster ID should be equal to the site id:
       ?assertEqual(
          {ok, Cluster1},
          ?ON(S1, classy:the_cluster())),
       ?assertEqual(
          [S1],
          ?ON(S1, classy:sites())),
       ?assertEqual(
          {ok, Cluster2},
          ?ON(S2, classy:the_cluster())),
       ?assertEqual(
          [S2],
          ?ON(S2, classy:sites())),
       %% Join the nodes:
       ?tp(notice, test_join_n2, RuntimeData),
       join(S2, S1),
       %% Verify state after join:
       ?assertEqual(
          {ok, Cluster1},
          ?ON(S1, classy:the_cluster())),
       ?assertEqual(
          {ok, Cluster1},
          ?ON(S2, classy:the_cluster())),
       ?assertSameSet(
          [S1, S2],
          ?ON(S1, classy:sites())),
       ?assertSameSet(
          [S1, S2],
          ?ON(S2, classy:sites())),
       %% Verify classy_membership:status:
       ?assertMatch(true, ?ON(S1, classy_membership:status(Cluster1, S1, S2))),
       ?assertMatch(true, ?ON(S2, classy_membership:status(Cluster1, S2, S1))),
       %%
       RuntimeData
     end,
     [ fun initialization_hooks/2
     , fun events_on_all_sites/1
     ]).

%% This testcase verifies the asynchronous post-join hook runner:
%%
%% - `join_node' doesn't return until the post-join hooks have
%%   completed;
%% - a concurrent join is refused while the hooks are running;
%% - leave/kick (local or remote) abort the running hooks, and the
%%   join caller receives `{error, aborted}';
%% - a crash of the hook child is reported to the join caller;
%% - if the node stops before the hooks complete, it automatically
%%   kicks itself from the cluster.
t_021_post_join_async(_) ->
  S1 = <<"s1">>,
  S2 = <<"s2">>,
  ?check_trace(
     #{timetrap => ?timetrap},
     begin
       N1 = create_start_site(S1, #{}),
       _N2 = create_start_site(S2, #{}),
       %%
       %% 1. A crash of the hook child is reported to the join caller
       %%    (crash is injected at the child's own trace point):
       %%
       ?tp(notice, test_phase1, #{}),
       CrashRef = ?inject_crash(
                     #{ ?snk_kind := classy_post_join_hooks
                      , phase     := start
                      , intent    := crash_me
                      },
                     snabbkaffe_nemesis:always_crash()),
       ?assertMatch(
          {error, post_join_failed},
          ?ON(S2, classy:join_node(N1, crash_me))),
       snabbkaffe_nemesis:fix_crash(CrashRef),
       %% Return to status quo:
       sync_kick(S2, S2, force, [S1, S2]),
       %%
       %% 2. The join doesn't return while the hook is blocked, and a
       %%    concurrent join is refused:
       %%
       ?tp(notice, test_phase2, #{}),
       delay_post_join(gate1, join1),
       K1 = async_join(S2, N1, join1),
       ?assertMatch(
          {error, node_is_joining_other},
          ?ON(S2, classy:join_node(N1, join))),
       %% Release the gate; now the join should succeed:
       ?tp(notice, gate1, #{}),
       ?assertMatch(
          {response, ok},
          erpc:wait_response(K1, 10_000)),
       ?assertSameSet([S1, S2], ?ON(S1, classy:sites())),
       %% Return to status quo:
       sync_kick(S2, S2, force, [S1, S2]),
       %%
       %% 3. Leave by self aborts the running hooks:
       %%
       delay_post_join(gate3, join3),
       K2 = async_join(S2, N1, join3),
       ?assertMatch(
          ok,
          ?ON(S2, classy:kick_site(S2, kick))),
       ?assertMatch(
          {response, {error, aborted}},
          erpc:wait_response(K2, 5_000)),
       ?assertEqual(
          [S2],
          ?ON(S2, classy:sites())),
       %% Return to status quo:
       sync_kick(S2, S2, force, [S1, S2]),
       %%
       %% 4. Remote kick aborts the running hooks:
       %%
       delay_post_join(gate4, join4),
       K3 = async_join(S2, N1, join4),
       timer:sleep(100),
       ?assertMatch(
          ok,
          ?ON(S1, classy:kick_site(S2, force))),
       ?assertMatch(
          {response, {error, aborted}},
          erpc:wait_response(K3, 5_000)),
       ?assertEqual(
          [S1],
          ?ON(S1, classy:sites())),
       %% Return to status quo:
       sync_kick(S2, S2, force, [S1, S2]),
       %%
       %% 5. If the node stops before the hooks complete, they are
       %%    replayed on the next startup:
       %%
       delay_post_join(gate5, join5),
       K4 = async_join(S2, N1, join5),
       timer:sleep(100),
       %% Stop the site while the hooks are running. The join caller
       %% receives an error:
       ok = stop_site(S2),
       _ = try erpc:wait_response(K4, 5_000) catch _:_ -> ok end,
       ?tp(notice, gate5, #{}),
       %% Restart the site: the hooks must be replayed:
       ?wait_async_action(
          restart_site(S2),
          #{ ?snk_kind    := classy_aborted_join
           , join_to_node := N1
           , cluster      := _
           }),
       timer:sleep(1000),
       %% The journaling marker must be cleared:
       ?assertEqual(
          [],
          ?ON(S2, classy_table:lookup(classy_node, pending_on_join_hook))),
       %% The site has aborted the join an kicked itself
       ?assertMatch([S1], ?ON(S1, classy:sites())),
       ?assertMatch([S2], ?ON(S2, classy:sites()))
     end,
     [ fun events_on_all_sites/1
     , fun classy_ct:no_unexpected_events/1
     ]).

%% This testcase verifies happy case of kicking node from the cluster:
t_030_kick(_) ->
  S1 = <<"s1">>,
  S2 = <<"s2">>,
  S3 = <<"s3">>,
  Sites = [S1, S2, S3],
  ?check_trace(
     #{timetrap => ?timetrap},
     begin
       %% Prepare the system:
       N1 = create_start_site(S1, #{}),
       N2 = create_start_site(S2, #{}),
       N3 = create_start_site(S3, #{}),
       #{ site := S1
        , cluster := Cluster1
        } = ?ON(S1, classy_node:hello()),
       join(S2, S1),
       join(S3, S1),
       %% Verify state:
       [?assertSameSet(
           Sites,
           ?ON(I, classy:sites()))
        || I <- Sites],
       %% Try to kick non-existent nodes, it should fail:
       ?assertMatch(
          {error, target_not_in_cluster},
          ?ON(S1, classy:kick_node('fake@node.local', force))),
       %% Kick N1 from the cluster from N3:
       {ok, SubRef} = snabbkaffe:subscribe(?match_event(#{?snk_kind := classy_init_clustering})),
       ?assertMatch(ok, ?ON(S3, classy:kick_node(N1, force))),
       %% Wait for completion of the operation:
       {ok, _} = snabbkaffe:receive_events(SubRef),
       wait_site_kicked(Sites, Cluster1, S1),
       %% Verify state:
       [?assertSameSet(
           [S2, S3],
           ?ON(I, classy:sites()))
        || I <- [S2, S3]],
       ?assertEqual(
          [S1],
          ?ON(S1, classy:sites())),
       %% Verify classy_membership:status kicked node should appear as false:
       [?assertEqual(
           J =/= S1,
           ?ON(I, classy_membership:status(Cluster1, I, J)))
        || I <- Sites, J <- Sites],
       %%
       #{ nodes => [N1, N2, N3]
        , sites => Sites
        , clusters => [Cluster1]
        }
     end,
     [ fun classy_ct:no_unexpected_events/1
     , fun events_on_all_sites/1
     ]).

%% This testcase verifies that when the node leaves the cluster by itself, it doesn't go through `kicked_remotely' routine:
t_031_leave_by_self(_) ->
  S1 = <<"s1">>,
  S2 = <<"s2">>,
  S3 = <<"s3">>,
  Sites = [S1, S2, S3],
  ?check_trace(
     #{timetrap => ?timetrap},
     begin
       %% Prepare the system:
       _N1 = create_start_site(S1, #{}),
       _N2 = create_start_site(S2, #{}),
       _N3 = create_start_site(S3, #{}),
       join(S2, S1),
       join(S3, S1),
       ?tp(notice, test_all_joined, #{}),
       ?assertEqual(
          [Sites || _ <- Sites],
          [?ON(I, classy:sites(all)) || I <- Sites]),
       %% Now all sites leave by themselves:
       ?assertMatch(ok, ?ON(S1, classy:kick_site(S1, leave))),
       ?assertMatch(ok, ?ON(S2, classy:kick_site(S2, leave))),
       ?assertMatch(ok, ?ON(S3, classy:kick_site(S3, leave))),
       ?tp(notice, test_all_kicked, #{}),
       ?retry(1000, 10,
              ?assertEqual(
                 [[I] || I <- Sites],
                 [?ON(I, classy:sites()) || I <- Sites]))
     end,
     [ fun classy_ct:no_unexpected_events/1
     , {'no_kicked_remotely',
        fun(Trace) ->
            ?assertMatch([], ?of_kind(?classy_kicked_remotely, Trace))
        end}
     ]).

%% This testcase verifies behavior when a node leaves a cluster and then re-joins it.
t_032_rejoin(_) ->
  S1 = <<"s1">>,
  S2 = <<"s2">>,
  Sites = [S1, S2],
  ?check_trace(
     #{timetrap => ?timetrap},
     begin
       %% Prepare the system:
       N1 = create_start_site(S1, #{}),
       N2 = create_start_site(S2, #{}),
       #{ site := S1
        } = ?ON(S1, classy_node:hello()),
       %% 1. Join for the first time:
       ?assertMatch(ok, ?ON(S2, classy:join_node(N1, join))),
       verify_cluster_connected(Sites),
       %% S2 leaves:
       ?assertMatch(ok, ?ON(S2, classy:kick_site(S2, leave))),
       ?retry(1000, 10,
              ?assertEqual(
                 [[I] || I <- Sites],
                 [?ON(I, classy:sites()) || I <- Sites])),
       %% S2 re-joins:
       ?assertMatch(ok, ?ON(S2, classy:join_node(N1, join))),
       %% All peer information should be restored:
       verify_cluster_connected(Sites),
       %% 2. Do the same to S1:
       ?assertMatch(ok, ?ON(S1, classy:kick_site(S1, leave))),
       %% Cluster splits up:
       ?retry(1000, 10,
              ?assertEqual(
                 [[I] || I <- Sites],
                 [?ON(I, classy:sites()) || I <- Sites])),
       %% S1 re-joins:
       ?assertMatch(ok, ?ON(S1, classy:join_node(N2, join))),
       %% All peer information should be restored:
       verify_cluster_connected(Sites)
     end,
     [ fun classy_ct:no_unexpected_events/1
     , {'no_kicked_remotely',
        fun(Trace) ->
            ?assertMatch([], ?of_kind(?classy_kicked_remotely, Trace))
        end}
     ]).

%% Verify that node can be kicked from the cluster while down:
t_040_kick_in_absentia(_) ->
  S1 = <<"s1">>,
  S2 = <<"s2">>,
  S3 = <<"s3">>,
  Sites = [S1, S2, S3],
  ?check_trace(
     #{timetrap => ?timetrap},
     begin
       %% Prepare the system:
       N1 = create_start_site(S1, #{}),
       N2 = create_start_site(S2, #{}),
       N3 = create_start_site(S3, #{}),
       #{ site := S1
        , cluster := Cluster1
        } = ?ON(S1, classy_node:hello()),
       ?assertMatch(ok, ?ON(S2, classy:join_node(N1, join))),
       ?assertMatch(ok, ?ON(S3, classy:join_node(N1, join))),
       wait_site_joined(Sites, Cluster1, S2),
       wait_site_joined(Sites, Cluster1, S3),
       %% Stop S1:
       stop_site(S1),
       %% Kick S1 from the cluster from S:
       ?assertMatch(ok, ?ON(S3, classy:kick_node(N1, kick))),
       wait_site_kicked([S2, S3], Cluster1, S1),
       %% Verify state:
       [?assertSameSet(
           [S2, S3],
           ?ON(I, classy:sites()))
        || I <- [S2, S3]],
       %% Bring S1 back up.
       %%   Upon realization that it got kicked, it should create a fresh cluster:
       {ok, SubRef} = snabbkaffe:subscribe(?match_event(#{ ?snk_kind := classy_init_clustering
                                                         , local := S1
                                                         , cluster := C
                                                         } when C =/= Cluster1)),
       ok = restart_site(S1),
       %% It should process the information about getting kicked:
       wait_site_kicked([S1], Cluster1, S1),
       {ok, _} = snabbkaffe:receive_events(SubRef),
       %% It should not rejoin the old cluster:
       [?assertSameSet(
           [S2, S3],
           ?ON(I, classy:sites()))
        || I <- [S2, S3]],
       %% It should forma a new singleton cluster instead:
       ?assertEqual(
          [S1],
          ?ON(S1, classy:sites())),
       #{ nodes => [N1, N2, N3]
        , sites => Sites
        , clusters => [Cluster1]
        }
     end,
     [ {"kicked_remotely_event",
        fun(#{nodes := [N1 | _]}, Trace) ->
            ?assertMatch(
               [_],
               [I || I = #{ ?snk_kind := classy_kicked_remotely
                          , ?snk_meta := #{node := N}
                          } <- Trace, N =:= N1])
        end}
     , fun classy_ct:no_unexpected_events/1
     , fun events_on_all_sites/1
     ]).

%% Verify `classy_node_monitor' functionality
t_042_node_monitoring(_) ->
  S1 = ~"s1",
  S2 = ~"s2",
  S3 = ~"s3",
  Sites = [S1, S2, S3],
  Subscribe = fun(N) ->
                  {ok, Sub} = snabbkaffe:subscribe(
                                ?match_event(#{?snk_kind := test_node_event}),
                                N,
                                5_000),
                  Sub
              end,
  ClassifyEvents = fun(Events) ->
                       maps:groups_from_list(
                         fun(#{local := L}) -> L end,
                         Events)
                   end,
  Receive = fun(Sub) ->
                {ok, Events} = snabbkaffe:receive_events(Sub),
                ClassifyEvents(Events)
            end,
  ?check_trace(
     #{timetrap => ?timetrap},
     begin
       %% Prepare the system:
       N1 = create_start_site(S1, #{}),
       N2 = create_start_site(S2, #{}),
       N3 = create_start_site(S3, #{}),
       %% Create Erlang distribution link between all sites:
       [?ON(I, net_adm:ping(J)) || I <- Sites, J <- [N1, N2, N3]],
       %% 0. Verify subscribe and unsubscribe:
       ?ON(S1,
           begin
             ?assertMatch(ok, classy_node_monitor:monitor_nodes(true)),
             %% Verify idempotency:
             ?assertMatch(ok, classy_node_monitor:monitor_nodes(true)),
             ?assertMatch(ok, classy_node_monitor:monitor_nodes(false)),
             %% Verify idempotency:
             ?assertMatch(ok, classy_node_monitor:monitor_nodes(false)),
             %% Verify automatic clean-up due to process termination:
             ?assertMatch(ok, classy_node_monitor:monitor_nodes(true))
           end),
       %% 1. Restart S2 while it's not in the cluster with the rest of
       %% the nodes. No notifications should be received:
       ?tp(notice, test_stage0, #{}),
       Sub0 = Subscribe(1),
       stop_site(S2),
       restart_site(S2),
       ?assertMatch(
          {timeout, []},
          snabbkaffe:receive_events(Sub0)),
       %% Start monitoring events:
       _ = [?ON(I, spawn(fun start_peer_conn_monitor/0)) || I <- Sites],
       timer:sleep(100),
       %% 2. Join nodes. Both should receive up notifications:
       ?tp(notice, test_stage1, #{}),
       Sub1 = Subscribe(2),
       ?ON(S2, classy:join_node(N1, join)),
       ?assertMatch(
          #{ N1 := [#{remote := N2, up := true}]
           , N2 := [#{remote := N1, up := true}]
           },
          Receive(Sub1)),
       %% 3. Restart S2 node. S1 should receive down and up notification:
       ?tp(notice, test_stage2, #{}),
       Sub2 = Subscribe(2),
       stop_site(S2),
       restart_site(S2),
       ?assertMatch(
          #{N1 := [#{remote := N2, up := false}, #{remote := N2, up := true}]},
          Receive(Sub2)),
       ?ON(S2, spawn(fun start_peer_conn_monitor/0)),
       timer:sleep(100),
       %% 4. Join S1 to S3 instead.
       ?tp(notice, test_stage3, #{}),
       Sub3 = Subscribe(4),
       ?ON(S1, classy:join_node(N3, join)),
       ?assertMatch(
          #{ N1 := [#{remote := N2, up := false}, #{remote := N3, up := true}]
           , N2 := [#{remote := N1, up := false}]
           , N3 := [#{remote := N1, up := true}]
           },
          Receive(Sub3)),
       ?tp(test_end, #{})
     end,
     [ fun classy_ct:no_unexpected_events/1
     , fun events_on_all_sites/1
     , {"no unexpected nodeup/nodedown events",
        fun(Trace0) ->
            %% Total number of nodeup/nodedown events should be equal
            %% to the sum of expected numbers of events at all stages:
            {Trace, _} = ?split_trace_at(#{?snk_kind := test_end}, Trace0),
            Events = ?of_kind(test_node_event, Trace),
            ?assertEqual(
               2 + 2 + 4,
               length(Events),
               ClassifyEvents(Events))
        end}
     ]).


start_peer_conn_monitor() ->
  classy_node_monitor:monitor_nodes(true),
  peer_conn_monitor_loop().

peer_conn_monitor_loop() ->
  receive
    {nodeup, Node} ->
      ?tp(test_node_event, #{remote => Node, local => node(), up => true});
    {nodedown, Node} ->
      ?tp(test_node_event, #{remote => Node, local => node(), up => false})
  end,
  peer_conn_monitor_loop().

%% Verify that join and kick can be forbidden via hooks:
t_050_pre_checks(_) ->
  S1 = <<"s1">>,
  S2 = <<"s2">>,
  Sites = [S1, S2],
  ?check_trace(
     #{timetrap => ?timetrap},
     begin
       %% Prepare the system:
       N1 = create_start_site(S1, #{}),
       N2 = create_start_site(S2, #{}),
       #{cluster := Cluster2} = ?ON(S2, classy_node:hello()),
       %% Inject hooks:
       ?ON(S1, classy:pre_join(
                 fun(_Cluster, _Remote, _Node, Intent, _Hello) ->
                     case Intent of
                       force -> ok;
                       _ -> {error, forbidden}
                     end
                 end,
                 0)),
       ?ON(S2, classy:pre_kick(
                 fun(_Cluster, _Remote, Intent) ->
                     case Intent of
                       force -> ok;
                       _ -> {error, forbidden}
                     end
                 end,
                 0)),
       %% Join is forbidden:
       ?assertEqual(
          {error, forbidden},
          ?ON(S1, classy:join_node(N2, join))),
       %% Force join:
       ?assertEqual(
          ok,
          ?ON(S1, classy:join_node(N2, force))),
       wait_site_joined(Sites, Cluster2, S1),
       %% Kick is forbidden:
       ?assertEqual(
          {error, forbidden},
          ?ON(S2, classy:kick_node(N1, kick))),
       %% Force kick:
       ?assertEqual(
          ok,
          ?ON(S2, classy:kick_node(N1, force)))
     end,
     [ fun classy_ct:no_unexpected_events/1
     , fun events_on_all_sites/1
     ]).

%% This testcase verifies functionality of `at_lower_level' API.
t_060_at_lower_level(_) ->
  S1 = <<"s1">>,
  ?check_trace(
     #{timetrap => ?timetrap},
     begin
       %% Prepare the system:
       _N1 = create_start_site(S1, #{}),
       ?block_until(#{?snk_kind := ?classy_enter_run_level, level := ready}),
       ct:sleep(100),
       ?assertEqual(?classy_rl_ready, ?ON(S1, classy:run_level())),
       %% 1. Normal flow
       {ok, Sub1} = snabbkaffe:subscribe(?match_event(#{?snk_kind := ?classy_enter_run_level}), 3, 5_000),
       ?assertMatch(
          hello,
          ?ON(S1,
                classy_boot:at_lower_level(
                  ?classy_rl_single,
                  fun() ->
                      ?defer_assert(?assertEqual(?classy_rl_single, classy:run_level())),
                      hello
                  end))),
       %% System automatically returns to "ready" state when temporary lowering is done:
       {ok, _} = snabbkaffe:receive_events(Sub1),
       ct:sleep(100),
       ?assertEqual(?classy_rl_ready, ?ON(S1, classy:run_level())),
       %% 2. Lowering function throws an exception. It should be re-thrown and run level must raise again:
       {ok, Sub2} = snabbkaffe:subscribe(?match_event(#{?snk_kind := ?classy_enter_run_level}), 1, 5_000),
       ?assertException(
          error, _,
          ?ON(S1,
                classy_boot:at_lower_level(
                  ?classy_rl_quorum,
                  fun() ->
                      error(mymy)
                  end))),
       {ok, _} = snabbkaffe:receive_events(Sub2),
       ct:sleep(100),
       ?assertEqual(?classy_rl_ready, ?ON(S1, classy:run_level()))
     end,
     [ {"run level transitions",
        fun(Trace) ->
            E = ?classy_enter_run_level,
            L = ?classy_leave_run_level,
            Filtered = [{Kind, Level} || #{?snk_kind := Kind, n := N, level := Level} <- Trace,
                                         Kind =:= E orelse Kind =:= L,
                                         ?predefined_run_level(N)],
            ?assertEqual(
               [ {E, single}, {E, cluster}, {E, quorum}, {E, ready}
                 %% 1.
               , {L, ready}, {L, quorum}, {L, cluster}
               , {E, cluster}, {E, quorum}, {E, ready}
                 %% 2.
               , {L, ready}, {E, ready}
               ],
               Filtered)
        end}
     , fun classy_ct:no_unexpected_events/1
     , fun events_on_all_sites/1
     ]).

%% Verify handling of timeouts during run level changes.
t_061_run_level_timeouts(_) ->
  ct:pal(asciiart:visible($., "Error messages are expected", [])),
  S1 = <<"s1">>,
  Lock = test_lock,
  ?check_trace(
     #{timetrap => ?timetrap},
     begin
       %% Setup:
       _N1 = create_start_site(S1, #{}),
       ?block_until(#{?snk_kind := ?classy_enter_run_level, level := ready}),
       Pred = ?match_event(#{?snk_kind := K} when K =:= rl_change;
                                                  K =:= ?classy_hook_failure;
                                                  K =:= ?classy_run_level_change_error),
       ?ON(S1,
           begin
             classy:on_run_level(
               fun(Action, Level) ->
                   ?predefined_run_level(Level) andalso
                     begin
                       ?tp(rl_change, #{Action => classy_boot:classify(Level)}),
                       timer:sleep(100)
                     end
               end,
               0)
           end),
       %% Suspend `classy_node' for the duration of the test, so it
       %% doesn't interfere:
       ok = ?ON(S1, sys:suspend(classy_node, 1000)),
       %% 1. First try setting run level multiple times, faster than
       %% the hooks can handle:
       ?tp(test_stage1, #{}),
       ?ON(S1, application:set_env(classy, hook_timeout, 1000)),
       {ok, Sub1} = snabbkaffe:subscribe(Pred, 100, 3000, 0),
       %% Set barrier (cleaned automatically via monitor):
       ?ON(S1,
           begin
             ok = classy_boot:set_barrier(Lock, ?classy_rl_single, [monitor]),
             ?assertMatch(?classy_rl_single, classy:run_level())
           end),
       %% Verify events:
       {_, Events1} = snabbkaffe:receive_events(Sub1),
       ?assertMatch(
          [ #{leave := ready}
          , #{leave := quorum}
          , #{leave := cluster}
          , #{enter := cluster}
          , #{enter := quorum}
          , #{enter := ready}
          ],
          Events1),
       %%   2. Verify that timeouts are handled normally:
       ?tp(test_stage3, #{}),
       ?ON(S1,
           begin
             application:set_env(classy, hook_timeout, 90)
           end),
       {ok, Sub3} = snabbkaffe:subscribe(Pred, 100, 3000, 0),
       ?ON(S1,
           begin
             ok = classy_boot:set_barrier(Lock, ?classy_rl_cluster, [monitor]),
             ?assertMatch(?classy_rl_cluster, classy:run_level())
           end),
       {_, Events3} = snabbkaffe:receive_events(Sub3),
       ?assertMatch(
          [ #{leave := ready}
          , #{?snk_kind := ?classy_hook_failure, reason := {error, {timeout, _}}}
          , #{leave := quorum}
          , #{?snk_kind := ?classy_hook_failure, reason := {error, {timeout, _}}}
          , #{enter := quorum}
          , #{?snk_kind := ?classy_hook_failure, reason := {error, {timeout, _}}}
          , #{enter := ready}
          , #{?snk_kind := ?classy_hook_failure, reason := {error, {timeout, _}}}
          ],
          Events3)
     end,
     [ fun events_on_all_sites/1
     ]).

%% Verify custom timeouts
t_063_custom_timeouts(_) ->
  S1 = ~"s1",
  ?check_trace(
     #{timetrap => ?timetrap},
     begin
       _N1 = create_start_site(S1, #{}),
       ?ON(S1,
           begin
             application:set_env(classy, hook_timeout, 100),
             classy_hook:insert(
               test_hook,
               fun() -> timer:sleep(1000) end,
               #{prio => 0, timeout => 2000}),
             classy_hook:insert(
               test_hook,
               fun() -> timer:sleep(2000) end,
               #{prio => 0, timeout => infinity}),
             ?assertMatch(
                ok,
                classy_hook:foreach(test_hook, []))
           end)
     end,
     fun(Trace) ->
         ?assertMatch(
            [],
            ?of_kind(?classy_hook_failure, Trace))
     end).

%% This testcase verifies site autoclean functionality
t_070_cleanup(_) ->
  S1 = <<"s1">>,
  S2 = <<"s2">>,
  S3 = <<"s3">>,
  Sites = [S1, S2, S3],
  AppConf = {familiar_app,
             #{ app => classy
              , env => #{ quorum                 => 2
                        , max_site_downtime      => 1
                        , forget_after           => 0
                        , rpc_timeout            => 100
                        , cleanup_check_interval => 100
                        }
              }},
  Conf = #{fixtures => [AppConf]},
  ?check_trace(
     #{timetrap => ?timetrap},
     begin
       %% Prepare system:
       N1 = create_start_site(S1, Conf),
       _N2 = create_start_site(S2, Conf),
       _N3 = create_start_site(S3, Conf),
       {ok, Cluster} = ?ON(S1, classy:the_cluster()),
       ?assertMatch(ok, ?ON(S2, classy:join_node(N1, join))),
       ?assertMatch(ok, ?ON(S3, classy:join_node(N1, join))),
       wait_site_joined(Sites, Cluster, S2),
       wait_site_joined(Sites, Cluster, S3),
       %% Stop two sites. Autoclean on S1 should not attempt to delete
       %% anything due to lack of quorum:
       stop_site(S2),
       stop_site(S3),
       ct:sleep(5_000),
       ?assertSameSet(Sites, ?ON(S1, classy:sites())),
       %% Bring up S2 and restore quorum, that should lead to deletion of S3:
       ?wait_async_action(
          restart_site(S2),
          #{?snk_kind := classy_member_leave, remote := S3}),
       wait_site_kicked([S1, S2], Cluster, S3),
       ?assertSameSet([S1, S2], ?ON(S1, classy:sites())),
       ?assertSameSet([S1, S2], ?ON(S2, classy:sites()))
     end,
     [ fun classy_ct:no_unexpected_events/1
     , fun events_on_all_sites/1
     ]).

%% This testcase verifies membership cleanup.
t_071_membership_forget(_) ->
  S1 = <<"s1">>,
  S2 = <<"s2">>,
  S3 = <<"s3">>,
  S4 = <<"s4">>,
  Sites = [S1, S2, S3, S4],
  ForgetAfterS = 1,
  WaitForget = ForgetAfterS * 1000 + 10,
  AppConf = {familiar_app,
             #{ app => classy
              , env => #{forget_after => ForgetAfterS}
              }},
  Conf = #{fixtures => [AppConf]},
  ?check_trace(
     #{timetrap => 30_000},
     begin
       %% Prepare the system:
       N1 = create_start_site(S1, Conf),
       _N2 = create_start_site(S2, Conf),
       _N3 = create_start_site(S3, Conf),
       _N4 = create_start_site(S4, Conf),
       [ok = ?ON(I, classy:join_node(N1, join)) || I <- [S2, S3, S4]],
       #{cluster := Cluster} = ?ON(S1, classy_node:hello()),
       [wait_site_joined(Sites, Cluster, I) || I <- [S2, S3, S4]],
       %% Stop S3. Its absence should prevent cleanup from doing anything.
       stop_site(S3),
       %% Kick S2, pass time and trigger cleanup at S1:
       ?ON(S1, classy:kick_site(S2, kick)),
       ct:sleep(WaitForget),
       ?ON(S1, classy_membership:cleanup(Cluster, S1, ForgetAfterS)),
       %% It should remain in the cluster for now, as S3 is out-of-sync:
       [?assertMatch(
           #{{Cluster, I} := #{peers := #{S1 := _, S2 := _, S3 := _, S3 := _}}},
           ?ON(I, classy_membership:dump()),
           #{at => I})
        || I <- [S1, S4]],
       %% Kick S3 (while it's stopped and out of sync):
       ?ON(S1, classy:kick_site(S3, kick)),
       wait_site_kicked([S1, S4], Cluster, S3),
       %% After S3 expires, S1 should have no problem deleting both S2 and S3:
       ct:sleep(WaitForget * 3),
       ?ON(S1, classy_membership:cleanup(Cluster, S1, ForgetAfterS)),
       #{{Cluster, S1} := S1Info = #{peers := PeersOfS1}} = ?ON(S1, classy_membership:dump()),
       ?assertMatch(
          #{peers := #{S1 := _, S4 := _}},
          S1Info),
       ?assertNot(
          maps:is_key(S2, PeersOfS1),
          S1Info),
       ?assertNot(
          maps:is_key(S3, PeersOfS1),
          S1Info)
     end,
     [ fun classy_ct:no_unexpected_events/1
     , fun events_on_all_sites/1
     ]).


%% This testcase verifies that sites that membership CRDT recovers
%% from lost packets. Packet loss is emulated by setting "acked_out"
%% counters to higher values.
t_080_desync(_) ->
  S1 = <<"s1">>,
  S2 = <<"s2">>,
  S3 = <<"s3">>,
  Sites = [S1, S2, S3],
  ?check_trace(
     #{timetrap => ?timetrap},
     begin
       %% Prepare system:
       N1 = create_start_site(S1, #{}),
       _N2 = create_start_site(S2, #{}),
       ?assertMatch(ok, ?ON(S2, classy:join_node(N1, join))),
       #{cluster := Cluster} = ?ON(S1, classy_node:hello()),
       %% Emulate de-sync by setting counters to very high values:
       ?force_ordering(
          #{?snk_kind := test_proceed},
          #{?snk_kind := classy_membership_sync_out}),
       ?ON(S1, classy_membership:reset_acked_out(Cluster, S1, S2, 1000)),
       ?ON(S2, classy_membership:reset_acked_out(Cluster, S2, S1, 1000)),
       ?tp(test_proceed, #{}),
       %% Wait until one of the sites detects the gap:
       ?block_until(#{?snk_kind := classy_membership_sync_gap}),
       %% Connect the third site to make sure the CRDT is healed:
       _N3 = create_start_site(S3, #{}),
       ?assertMatch(ok, ?ON(S3, classy:join_node(N1, join))),
       [?retry(
           1000,
           10,
           ?assertSameSet(
              Sites,
              ?ON(I, classy:sites())))
        || I <- Sites]
     end,
     [ fun classy_ct:no_unexpected_events/1
     , fun events_on_all_sites/1
     ]).

%% This testcase emulates a scenario that occurs during migration from
%% legacy cluster management system (e.g. based on mnesia) to classy.
%% Initially, both nodes start disconnected, but their cluster IDs are
%% set to the same value, as it happens when the node initialization
%% hook detects presence of a legacy cluster, and maps it to the
%% classy cluster ID.
%%
%% Then the nodes are implicitly connected via `extra_sync_targets'
%% hook, that lets them discover each other, skipping the side effects
%% that usually run during normal join/leave.
t_085_extra_sync_targets(_) ->
  S1 = ~"s1",
  S2 = ~"s2",
  Sites = [S1, S2],
  ?check_trace(
     #{timetrap => ?timetrap},
     begin
       %% Prepare system:
       Nodes = [create_start_site(I, #{cluster_id => ~"migration"}) || I <- Sites],
       %% 1. Verify that both sites start as singletons:
       ct:sleep(2000),
       [?assertMatch(
           [I],
           ?ON(I, classy:sites(all))) || I <- Sites],
       [?assertMatch(
           [_],
           ?ON(I, classy:nodes(all))) || I <- Sites],
       %% 2. Enable extra sync targets:
       Hook = fun(~"migration") -> Nodes;
                 (_) -> []
              end,
       [?ON(I, classy:extra_sync_targets(Hook)) || I <- Sites],
       wait_site_joined([S2], ~"migration", S1),
       wait_site_joined([S1], ~"migration", S2),
       %% 3. Cluster should be formed:
       ct:sleep(10),
       [?assertMatch(
           Sites,
           ?ON(I, classy:sites(all))) || I <- Sites],
       [?assertMatch(
           Nodes,
           ?ON(I, classy:nodes(all))) || I <- Sites]
     end,
     [ fun classy_ct:no_unexpected_events/1
     , {"no join leave hooks",
        fun(Trace) ->
            Kinds = [classy_member_leave],
            ?assertMatch(
               [],
               ?of_kind(Kinds, Trace))
        end}
     ]).

%% This testcase verifies `classy:info/0' and `classy:info/1'
t_090_info(_) ->
  S1 = <<"s1">>,
  S2 = <<"s2">>,
  Sites = [S1, S2],
  EnrichInfo = fun(Info) ->
                   Info#{hello => world}
               end,
  ?check_trace(
     #{timetrap => ?timetrap},
     begin
       %% Prepare system:
       N1 = create_start_site(S1, #{}),
       N2 = create_start_site(S2, #{}),
       [?block_until(#{?snk_kind := ?classy_enter_run_level, level := ready, local := I}) || I <- Sites],
       [?ON(I, classy:enrich_site_info(EnrichInfo, 0))
        || I <- Sites],
       %% Verify functions in singleton clusters:
       #{ cluster     := Cluster1
        , site        := S1
        , peers       := Peers1_0
        , last_update := _
        , hello       := world
        , n_restarts  := 1
        } = I1_0 = ?ON(S1, classy:info()),
       #{ cluster     := Cluster2_0
        , site        := S2
        , peers       := Peers2_0
        , last_update := _
        , hello       := world
        , n_restarts  := 1
        } = I2_0 = ?ON(S2, classy:info()),
       ?assert(is_binary(Cluster1)),
       ?assertNotEqual(Cluster1, Cluster2_0),
       ?assertEqual(0, maps:size(Peers1_0)),
       ?assertEqual(0, maps:size(Peers2_0)),
       %%
       ?assertMatch(
          #{ infos  :=
               #{ N1 := I1_0
                , N2 := I2_0
                }
           , bad_nodes :=
               #{'fake@node.local' := {error, {erpc, _}}}
           },
          ?ON(S1, classy:info([N1, N2, 'fake@node.local']))),
       %% Form cluster:
       ?assertMatch(ok, ?ON(S2, classy:join_node(N1, join))),
       wait_site_joined(Sites, Cluster1, S2),
       %% Verify `classy:info/1':
       [?assertMatch(
           #{ infos :=
                #{ N1 := #{ cluster := Cluster1
                          , site := S1
                          , peers := #{S2 := #{node := N2, connected := true, last_update := _}}
                          }
                 , N2 := #{ cluster := Cluster1
                          , site := S2
                          , peers := #{S1 := #{node := N1, connected := true, last_update := _}}
                          }
                 }
            },
           ?ON(I, classy:info([N1, N2])))
        || I <- [S1, S2]],
       ok
     end,
     [ fun classy_ct:no_unexpected_events/1
     , fun events_on_all_sites/1
     ]).

%% This testcase verifies behavior or `node_of_site' function when
%% peer goes down. `OnlyLive' flag should prevent this function from
%% returning an old node name.
t_091_node_of_site(_) ->
  S1 = <<"s1">>,
  S2 = <<"s2">>,
  Sites = [S1, S2],
  ?check_trace(
     #{timetrap => ?timetrap},
     begin
       %% Prepare system:
       N1 = create_start_site(S1, #{}),
       N2 = create_start_site(S2, #{}),
       #{cluster := Cluster1} = ?ON(S1, classy_node:hello()),
       NodeMap = #{S1 => N1, S2 => N2},
       %% Verify function in singleton clusters:
       [?assertEqual(
           {ok, maps:get(I, NodeMap)},
           ?ON(I, classy:node_of_site(I, OnlyLive)))
        || I <- Sites, OnlyLive <- [true, false]],
       [?assertMatch(
           {error, {_, J}},
           ?ON(I, classy:node_of_site(J, OnlyLive)))
        || I <- Sites, J <- Sites, I =/= J, OnlyLive <- [true, false]],
       %%    Verify node_to_site:
       ?assertEqual(
           {ok, #{N1 => S1}},
          ?ON(S1, classy:node_to_site())),
       ?assertEqual(
           {ok, #{N2 => S2}},
          ?ON(S2, classy:node_to_site())),
       %% Form cluster:
       ?assertMatch(ok, ?ON(S2, classy:join_node(N1, join))),
       wait_site_joined(Sites, Cluster1, S2),
       %% Verify `classy:info':
       [?assertEqual(
           {ok, maps:get(J, NodeMap)},
           ?ON(I, classy:node_of_site(J, OnlyLive)))
        || I <- Sites, J <- Sites, OnlyLive <- [true, false]],
       %%    Verify node_to_site:
       [?assertEqual(
           {ok, #{N1 => S1, N2 => S2}},
           ?ON(I, classy:node_to_site()))
        || I <- [S1, S2]],
       %% Shut down S2 and verify that S1 reacted on changes:
       stop_site(S2),
       ?block_until(#{?snk_kind := classy_peer_disconnected, site := S2}),
       ct:sleep(100),
       ?assertEqual(
          {error, {disconnected, S2}},
          ?ON(S1, classy:node_of_site(S2, true))),
       ?assertEqual(
          {ok, N2},
          ?ON(S1, classy:node_of_site(S2, false))),
       %%    Verify node_to_site doesn't change (returns last known node name):
       ?assertEqual(
          {ok, #{N1 => S1, N2 => S2}},
          ?ON(S1, classy:node_to_site()))
     end,
     [ fun classy_ct:no_unexpected_events/1
     , fun events_on_all_sites/1
     ]).

t_092_link_detect(_) ->
  S1 = <<"s1">>,
  S2 = <<"s2">>,
  Sites = [S1, S2],
  ?check_trace(
     #{timetrap => ?timetrap},
     begin
       %% Prepare system:
       N1 = create_start_site(S1, #{}),
       N2 = create_start_site(S2, #{}),
       #{cluster := Cluster} = ?ON(S1, classy_node:hello()),
       CInfo1 = classy:info([N1, N2]),
       %% Sites are disconnected:
       %%   Bidi:
       ?assertEqual(
          {ok, false},
          classy_partition:bidi_link(CInfo1, N1, N2),
          CInfo1),
       ?assertEqual(
          {ok, false},
          classy_partition:bidi_link(CInfo1, N2, N1),
          CInfo1),
       %%  Unid:
       ?assertEqual(
          {ok, false},
          classy_partition:unid_link(CInfo1, N1, N2),
          CInfo1),
       ?assertEqual(
          {ok, false},
          classy_partition:unid_link(CInfo1, N2, N1),
          CInfo1),
       %% Join sites:
       ?ON(S2, classy:join_node(N1, join)),
       wait_site_joined(Sites, Cluster, S2),
       %% Now joined sites should have a bidirectional link:
       CInfo2 = classy:info([N1, N2]),
       ?assertEqual(
          {ok, true},
          classy_partition:bidi_link(CInfo2, N1, N2),
          CInfo2),
       ?assertEqual(
          {ok, true},
          classy_partition:bidi_link(CInfo2, N2, N1),
          CInfo2),
       %% Uni-d as well:
       ?assertEqual(
          {ok, true},
          classy_partition:unid_link(CInfo2, N1, N2),
          CInfo2),
       ?assertEqual(
          {ok, true},
          classy_partition:unid_link(CInfo2, N2, N1),
          CInfo2),
       %% Stop one of the sites:
       stop_site(S2),
       ?block_until(#{?snk_kind := classy_peer_disconnected, site := S2}),
       ct:sleep(100),
       CInfo3 = classy:info([N1, N2]),
       %% We can still derive that there's no bidirectional link:
       ?assertEqual(
          {ok, false},
          classy_partition:bidi_link(CInfo3, N1, N2),
          CInfo3),
       ?assertEqual(
          {ok, false},
          classy_partition:bidi_link(CInfo3, N2, N1),
          CInfo3),
       %% Unid:
       ?assertEqual(
          {ok, false},
          classy_partition:unid_link(CInfo3, N1, N2),
          CInfo3),
       ?assertEqual(
          {error, insufficient_data},
          classy_partition:unid_link(CInfo3, N2, N1),
          CInfo3),
       %% Both sites are missing:
       ?assertEqual(
          {error, insufficient_data},
          classy_partition:bidi_link(CInfo3, 'missing1@badhost', 'missing2@badhost'),
          CInfo3)
     end,
     [ fun classy_ct:no_unexpected_events/1
     , fun events_on_all_sites/1
     ]).

%% This testcase verifies `classy_site_metadata:s_*' set of APIs
t_093_site_props(_) ->
  S1 = <<"s1">>,
  S2 = <<"s2">>,
  ?check_trace(
     #{timetrap => ?timetrap},
     begin
       N1 = create_start_site(S1, #{}),
       #{ site := S1
        , cluster := Cluster1
        } = ?ON(S1, classy_node:hello()),
       _N2 = create_start_site(S2, #{}),
       %% First, all globals are empty:
       ?assertEqual(#{}, ?ON(S1, classy_site_metadata:s_get_all())),
       %% Set a global:
       ?assertMatch(ok, ?ON(S1, classy_site_metadata:s_set(foo, foo))),
       ?assertMatch(ok, ?ON(S2, classy_site_metadata:s_set(bar, bar))),
       ?assertMatch([foo], ?ON(S1, classy_site_metadata:s_lookup(foo))),
       ?assertMatch([bar], ?ON(S2, classy_site_metadata:s_lookup(bar))),
       ?assertEqual(
          {ok, [1]},
          ?ON(S1, classy_site_metadata:s_atomically([{d, foo}, {w, bar, bar1}, {then, 1}]))),
       %% Restart node, the value should remain:
       [stop_site(I) || I <- [S1, S2]],
       [restart_site(I) || I <- [S1, S2]],
       ?assertEqual(#{bar => bar1}, ?ON(S1, classy_site_metadata:s_get_all())),
       %% Join the nodes:
       ?assertMatch(ok, ?ON(S2, classy:join_node(N1, join))),
       wait_site_joined([S1, S2], Cluster1, S2),
       %% Both should retain their site properties:
       ?assertEqual(#{bar => bar1}, ?ON(S1, classy_site_metadata:s_get_all())),
       ?assertEqual(#{bar => bar}, ?ON(S2, classy_site_metadata:s_get_all())),
       %% Test deletion.
       ?assertMatch(ok, ?ON(S1, classy_site_metadata:s_delete(bar))),
       ?assertMatch([], ?ON(S1, classy_site_metadata:s_lookup(bar))),
       %% Restart site, deletion should be preserved:
       stop_site(S1),
       restart_site(S1),
       ?assertMatch([], ?ON(S1, classy_site_metadata:s_lookup(bar)))
     end,
     [ fun classy_ct:no_unexpected_events/1
     ]).

%% This testcase verifies basic functionality of autocluster.
t_100_autocluster(_) ->
  S1 = <<"s1">>,
  S2 = <<"s2">>,
  Sites = [S1, S2],
  ?check_trace(
     #{timetrap => ?timetrap},
     begin
       %% Prepare system:
       N1 = create_start_site(S1, #{}),
       N2 = create_start_site(S2, #{}),
       #{cluster := Cluster1} = ?ON(S1, classy_node:hello()),
       #{cluster := Cluster2} = ?ON(S2, classy_node:hello()),
       %% Disable autocluster for now:
       [?ON(I, classy_autocluster:disable()) || I <- Sites],
       %% Update the discovery strategy:
       Strategy = {static, #{seeds => [N1, N2]}},
       [?ON(I,
            application:set_env(classy, discovery_strategy, Strategy))
        || I <- Sites],
       %% Verify candidates function's return:
       ?assertEqual(
          {ok, [{Cluster2, S2, N2}]},
          ?ON(S1, classy_autocluster:candidates())),
       ?assertEqual(
          {ok, [{Cluster1, S1, N1}]},
          ?ON(S2, classy_autocluster:candidates())),
       %% Enable autocluster and wait until it does its job:
       [?ON(I, classy_autocluster:enable()) || I <- Sites],
       ?block_until(#{?snk_kind := classy_member_join}),
       ct:sleep(1000),
       %% Verify that sites formed the cluster:
       ?retry(100, 100,
              begin
                [?assertSameSet(
                    Sites,
                    ?ON(I, classy:sites()),
                    I)
                 || I <- Sites]
              end)
     end,
     [ fun classy_ct:no_unexpected_events/1
     , fun events_on_all_sites/1
     ]).

t_110_autocluster_ignore_known(_) ->
  S1 = <<"s1">>,
  S2 = <<"s2">>,
  S3 = <<"s3">>,
  Sites = [S1, S2],
  ?check_trace(
     #{timetrap => ?timetrap},
     begin
       %% Prepare system. Only 2 sites are active in the beginning:
       N1 = create_start_site(S1, #{}),
       N2 = create_start_site(S2, #{}),
       N3 = create_start_site(S3, #{}),
       stop_site(S3),
       %% Update the discovery strategy in the runtime:
       Strategy = {static, #{seeds => [N1, N2, N3]}},
       [?ON(I,
            application:set_env(classy, discovery_strategy, Strategy))
        || I <- Sites],
       ?block_until(#{?snk_kind := classy_member_join}),
       ct:sleep(1000),
       %% Verify that sites formed the cluster:
       ?retry(100, 10,
              begin
                [?assertSameSet(
                    [S1, S2],
                    ?ON(I, classy:sites()),
                    I)
                 || I <- [S1, S2]]
              end),
       %% S1 kicks S2:
       ok = ?ON(S1, classy:kick_site(S2, kick)),
       %% Let a few discovery intervals pass (CT sets it to 100):
       ct:sleep(1000),
       %% S2 doesn't re-join back:
       ?assertMatch(
          #{infos := #{ N1 := #{peers := P1}
                      , N2 := #{peers := P2}
                      }} when P1 =:= #{} andalso
                              P2 =:= #{},
           classy:info([N1, N2])),
       %% But autocluster on S2 is still enabled:
       ?assert(?ON(S2, classy_autocluster:is_active())),
       %% Remove S1 from the picture:
       stop_site(S1),
       %% Now restart S3. S2 should join it:
       restart_site(S3),
       ?retry(100, 100,
              begin
                [?assertSameSet(
                    [S2, S3],
                    ?ON(I, classy:sites()),
                    I)
                 || I <- [S2, S3]]
              end)
     end,
     [ fun classy_ct:no_unexpected_events/1
     , fun events_on_all_sites/1
     ]).

%% A site with the `singleton' discovery strategy never becomes a member of a
%% multi-site cluster: it does not join other sites, and other sites (their
%% autocluster included) do not join it.
t_120_singleton_strategy(_) ->
  S1 = <<"s1">>,
  S2 = <<"s2">>,
  ?check_trace(
     #{timetrap => ?timetrap},
     begin
       N1 = create_start_site(S1, #{}),
       N2 = create_start_site(S2, #{}),
       {ok, Cluster1} = ?ON(S1, classy:the_cluster()),
       {ok, Cluster2} = ?ON(S2, classy:the_cluster()),
       Singleton = {singleton, #{}},
       Manual = {manual, #{}},
       %% 1. A singleton site does not join another site, even when asked to:
       ok = ?ON(S2, application:set_env(classy, discovery_strategy, Singleton)),
       ?assert(?ON(S2, classy_discovery_strategy:is_singleton_strategy())),
       ?assertNot(?ON(S1, classy_discovery_strategy:is_singleton_strategy())),
       %% The site reports in the hello message whether it uses the strategy:
       ?assertMatch(#{singleton_strategy := true}, ?ON(S2, classy_node:hello())),
       ?assertMatch(#{singleton_strategy := false}, ?ON(S1, classy_node:hello())),
       ?assertEqual({error, {singleton_strategy, N2}},
                    ?ON(S2, classy:join_node(N1, join))),
       %% 2. Other sites do not join a singleton site, even when asked to:
       ok = ?ON(S2, application:set_env(classy, discovery_strategy, Manual)),
       ok = ?ON(S1, application:set_env(classy, discovery_strategy, Singleton)),
       ?assertEqual({error, {singleton_strategy, N1}},
                    ?ON(S2, classy:join_node(N1, join))),
       %% Nothing has changed:
       ?assertSameSet([S1], ?ON(S1, classy:sites()), S1),
       ?assertSameSet([S2], ?ON(S2, classy:sites()), S2),
       ?assertEqual({ok, Cluster1}, ?ON(S1, classy:the_cluster())),
       ?assertEqual({ok, Cluster2}, ?ON(S2, classy:the_cluster())),
       %% 3. Autocluster of the other site does not join it either. Let a few
       %% discovery intervals pass (CT sets it to 100):
       Strategy = {static, #{seeds => [N1]}},
       ok = ?ON(S2, application:set_env(classy, discovery_strategy, Strategy)),
       ct:sleep(1000),
       ?assertSameSet([S1], ?ON(S1, classy:sites()), S1),
       ?assertSameSet([S2], ?ON(S2, classy:sites()), S2),
       ?assert(?ON(S2, classy_autocluster:is_active())),
       %% 4. Once the restriction is lifted, the same autocluster joins:
       ok = ?ON(S1, application:set_env(classy, discovery_strategy, Strategy)),
       ?block_until(#{?snk_kind := classy_member_join}),
       ?retry(100, 10,
              begin
                ?assertSameSet([S1, S2], ?ON(S1, classy:sites()), S1),
                ?assertSameSet([S1, S2], ?ON(S2, classy:sites()), S2)
              end)
     end,
     [ fun classy_ct:no_unexpected_events/1
     , fun events_on_all_sites/1
     ]).

%% Hooks registered with `classy:hello_custom_data/2' add entries to the hello
%% message of the site. The entries cannot replace the mandatory ones. `pre_join'
%% hooks receive the hello message of the remote site.
t_130_hello_custom_data(_) ->
  S1 = <<"s1">>,
  S2 = <<"s2">>,
  ?check_trace(
     #{timetrap => ?timetrap},
     begin
       N1 = create_start_site(S1, #{}),
       _N2 = create_start_site(S2, #{}),
       {ok, Cluster1} = ?ON(S1, classy:the_cluster()),
       %% 1. The hooks add entries to the hello message of the site. If several
       %%    hooks return the same key, the hook with the highest priority wins:
       _ = ?ON(S1, classy:hello_custom_data(fun ?MODULE:hello_custom_low/0, -1)),
       _ = ?ON(S1, classy:hello_custom_data(fun ?MODULE:hello_custom/0, 0)),
       ?assertMatch(#{site := S1, custom_key := 42}, ?ON(S1, classy_node:hello())),
       %% 2. The hooks cannot replace the mandatory entries of the message, and
       %%    an entry with a key that is not an atom is ignored:
       _ = ?ON(S1, classy:hello_custom_data(fun ?MODULE:hello_override/0, 0)),
       _ = ?ON(S1, classy:hello_custom_data(fun ?MODULE:hello_override_cluster/0, 0)),
       _ = ?ON(S1, classy:hello_custom_data(fun ?MODULE:hello_override_mem_data/0, 0)),
       _ = ?ON(S1, classy:hello_custom_data(fun ?MODULE:hello_invalid/0, 0)),
       #{ site := S1, cluster := Cluster1, mem_data := MemData, custom_key := 42 } =
         Hello = ?ON(S1, classy_node:hello()),
       ?assertNotEqual(?OVERRIDE, MemData),
       ?assertNot(maps:is_key(?INVALID_KEY, Hello)),
       %% 3. `pre_join' hooks receive the hello message of the remote site:
       _ = ?ON(S2, classy:pre_join(fun ?MODULE:pre_join_with_hello/5, 0)),
       ok = ?ON(S2, classy:join_node(N1, join)),
       #{ args := Args, hello := ReceivedHello } =
         ?ON(S2, persistent_term:get({?MODULE, pre_join_with_hello})),
       ?assertEqual({Cluster1, S1, N1, join}, Args),
       ?assertMatch(#{ site := S1, cluster := Cluster1, mem_data := _
                     , custom_key := 42, singleton_strategy := false },
                    ReceivedHello),
       %% The join was not prevented by the hook:
       ?assertSameSet([S1, S2], ?ON(S1, classy:sites()), S1),
       ?assertSameSet([S1, S2], ?ON(S2, classy:sites()), S2),
       %% 4. Hooks that do not take the hello message are rejected:
       ?assertEqual({error, function_clause},
                    ?ON(S2, try classy:pre_join(fun ?MODULE:pre_join_old_signature/4, 0) of
                              Ret -> Ret
                          catch
                              Class:Reason:_Stacktrace -> {Class, Reason}
                          end))
     end,
     [ fun classy_ct:no_unexpected_events/1
     , fun events_on_all_sites/1
     ]).

%% This testcase verifies that n_restarts counter increments every
%% time when the site is started. It also verifies ID generation
%% functions that depend on that counter.
t_200_n_restarts(_) ->
  S = <<"s1">>,
  ?check_trace(
     #{timetrap => ?timetrap},
     begin
       create_start_site(S, #{}),
       ?assertEqual(
          1,
          ?ON(S, classy:n_restarts())),
       %% Verify regular UID tuples:
       {1, UI1} = ?ON(S, classy_uid:site_unique_tuple()),
       {1, UI2} = ?ON(S, classy_uid:site_unique_tuple()),
       {S, 1, UI3} = ?ON(S, classy_uid:cluster_unique_tuple()),
       {S, 1, UI4} = ?ON(S, classy_uid:cluster_unique_tuple()),
       ?assertEqual(
          [UI1, UI2, UI3, UI4],
          lists:uniq([UI1, UI2, UI3, UI4])),
       [begin
          stop_site(S),
          restart_site(S),
          ?assertEqual(
             Nr,
             ?ON(S, classy:n_restarts())),
          %% Verify regular UID tuples:
          ?assertMatch(
             {Nr, UI} when is_integer(UI),
             ?ON(S, classy_uid:site_unique_tuple())),
          ?assertMatch(
             {S, Nr, UI} when is_integer(UI),
             ?ON(S, classy_uid:cluster_unique_tuple()))
        end
        || Nr <- lists:seq(2, 5)]
     end,
     [ fun classy_ct:no_unexpected_events/1
     , fun events_on_all_sites/1
     ]).

%% This testcase verifies normal operation and error handling in `classy_lib:multicall' API.
t_300_rpc(_) ->
  S1 = <<"s1">>,
  S2 = <<"s2">>,
  SB = <<"sbad">>,
  ?check_trace(
     #{timetrap => ?timetrap},
     begin
       %% Prepare
       N1 = create_start_site(S1, #{}),
       N2 = create_start_site(S2, #{}),
       {ok, Cluster} = ?ON(S1, classy:the_cluster()),
       ?assertMatch(ok, ?ON(S2, classy:join_node(N1, join))),
       wait_site_joined([S1, S2], Cluster, S2),
       %% Tests:
       ?assertEqual(
          #{ S1 => {ok, N1}
           , S2 => {ok, N2}
           , SB => {error, site_is_down}
           },
          ?ON(S1,
              classy_lib:multicall(
                #{S => {erlang, node, []} || S <- [S1, S2, SB]},
                5_000))),
       %% Handling of throw:
       ?assertEqual(
          #{ S1 => {error, {throw, {foo, S1}}}
           , S2 => {error, {throw, {foo, S2}}}
           , SB => {error, site_is_down}
           },
          ?ON(S1,
              classy_lib:multicall(
                #{S => {erlang, throw, [{foo, S}]} || S <- [S1, S2, SB]},
                5_000))),
       %% Handling of errors:
       ?assertMatch(
          #{ S1 := {error, {error, {foo, S1}, _}}
           , S2 := {error, {error, {foo, S2}, _}}
           , SB := {error, site_is_down}
           },
          ?ON(S1,
              classy_lib:multicall(
                #{S => {erlang, error, [{foo, S}]} || S <- [S1, S2, SB]},
                5_000))),
       ?assertEqual(
          #{ S1 => {error, {exit, {foo, S1}}}
           , S2 => {error, {exit, {foo, S2}}}
           , SB => {error, site_is_down}
           },
          ?ON(S1,
              classy_lib:multicall(
                #{S => {erlang, exit, [{foo, S}]} || S <- [S1, S2, SB]},
                5_000))),
       McallTimeout = 500,
       {Time, TimedOutVal} =
          ?ON(S1,
              timer:tc(
                fun() ->
                    classy_lib:multicall(
                      #{S => {timer, sleep, [1_000]} || S <- [S1, S2, SB]},
                      McallTimeout)
                end,
                [],
                millisecond)),
       ?assertEqual(
          #{ S1 => {error, timeout}
           , S2 => {error, timeout}
           , SB => {error, site_is_down}
           },
          TimedOutVal),
       ?give_or_take(McallTimeout, 50, Time),
       %% Multiple calls to the same site with tags:
       ?assertEqual(
          #{ {S2, 1} => {ok, N2}
           , {S2, 2} => {ok, N2}
           },
          ?ON(S1,
              classy_lib:multicall(
                #{ {S2, 1} => {erlang, node, []}
                 , {S2, 2} => {erlang, node, []}
                 },
                5_000))),
       ok
     end,
     [fun classy_ct:no_unexpected_events/1]).

%% This testcase verifies behavior of RPC when a node gets stopped amidst a multicall:
t_310_rpc_to_failing_node(_) ->
  S1 = <<"s1">>,
  S2 = <<"s2">>,
  ?check_trace(
     #{timetrap => ?timetrap},
     begin
       %% Prepare
       N1 = create_start_site(S1, #{}),
       _N2 = create_start_site(S2, #{}),
       {ok, Cluster} = ?ON(S1, classy:the_cluster()),
       ?assertMatch(ok, ?ON(S2, classy:join_node(N1, join))),
       wait_site_joined([S1, S2], Cluster, S2),
       %% Test:
       FS2 = {get_cluster(), S2},
       spawn_link(
         fun() ->
             timer:sleep(1000),
             familiar:stop_site(FS2)
         end),
       ?assertEqual(
          #{S2 => {error, {erpc, noconnection}}},
          ?ON(S1,
              classy_lib:multicall(
                #{S2 => {timer, sleep, [30_000]}},
                30_000))),
       ok
     end,
     [fun classy_ct:no_unexpected_events/1]).

%% This testcase verifies various scenarios related to 2PC that lead
%% to abort and rollback.
t_400_vote_smoke_abort(_) ->
  S1 = <<"s1">>,
  S2 = <<"s2">>,
  S3 = <<"s3">>,
  Sites = [S1, S2, S3],
  Ref1 = vote1,
  Ref2 = vote2,
  Ref3 = vote3,
  ?check_trace(
     #{timetrap => ?timetrap},
     begin
       N1 = create_start_site(S1, #{}),
       N2 = create_start_site(S2, #{}),
       N3 = create_start_site(S3, #{}),
       Nodes = [N1, N2, N3],
       {ok, Cluster} = ?ON(S1, classy:the_cluster()),
       ?assertEqual(ok, ?ON(S2, classy:join_node(N1, join))),
       ?assertEqual(ok, ?ON(S3, classy:join_node(N1, join))),
       wait_site_joined(Sites, Cluster, S2),
       wait_site_joined(Sites, Cluster, S3),
       %% Immediate failure, missing site:
       ?tp(test_stage, #{n => 1}),
       ?assertEqual(
          {error, #{<<"bad_site">> => {error, site_is_down}}},
          ?ON(S1,
              classy_vote:create(#{ tag     => Ref1
                                  , actions => #{<<"bad_site">> => make_vote(true, true, Ref1, 1)}
                                  , post_vote => make_post_vote(Ref1)
                                  }))),
       verify_no_votes(Nodes),
       %% Pre-vote fail:
       ?assertEqual(
          {error, #{S => {ok, false} || S <- [S1, S2, S3]}},
          ?ON(S1,
              classy_vote:create(#{ tag => Ref2
                                  , actions  => #{Site => make_vote(false, false, Ref2, 1) || Site <- [S1, S2, S3]}
                                  , post_vote => make_post_vote(Ref2)
                                  }))),
       verify_no_votes(Nodes),
       %% Vote stage fails:
       {ok, ID3} = ?ON(S1,
                       classy_vote:create(#{ tag => Ref3
                                           , actions => #{ S2 => make_vote(true, true, Ref3, 1)
                                                         , S3 => make_vote(true, false, Ref3, 1)
                                                         }
                                           , post_vote => make_post_vote(Ref3)
                                           })),
       ?assertNot(classy_vote:test_wait_conclude(ID3)),
       verify_no_votes(Nodes),
       Nodes
     end,
     [ fun classy_ct:no_unexpected_events/1
     , fun events_on_all_sites/1
     , {"rollback events",
        fun([_N1, N2, N3], Trace) ->
            ?assertMatch(
               [ #{ref := Ref3}
               ],
               ?of_node(N2, ?of_kind(classy_test_vote_rollback, Trace))),
            ?assertMatch(
               [ #{ref := Ref3}
               ],
               ?of_node(N3, ?of_kind(classy_test_vote_rollback, Trace))),
            ?assertMatch(
               [],
               ?of_kind(classy_test_vote_commit, Trace)),
            ?assertMatch(
               [#{ref := Ref3, result := false}],
               ?of_kind(classy_test_post_vote, Trace))
        end}
     | classy_vote:trace_props()
     ]).

%% Verify that timeout leads to aborted transaction:
t_401_vote_timeout(_) ->
  S1 = <<"s1">>,
  S2 = <<"s2">>,
  S3 = <<"s3">>,
  Ref1 = vote1,
  ?check_trace(
     #{timetrap => ?timetrap},
     begin
       N1 = create_start_site(S1, #{}),
       N2 = create_start_site(S2, #{}),
       N3 = create_start_site(S3, #{}),
       Nodes = [N1, N2, N3],
       join(S2, S1),
       join(S3, S1),
       ?force_ordering(
          #{?snk_kind := test_go},
          #{?snk_kind := classy_test_vote_prep, for_real := true}),
       {ok, ID} = ?ON(S1,
                      classy_vote:create(#{ tag => Ref1
                                          , actions => #{ S => make_vote(true, true, Ref1, 1) ||
                                                          S <- [S2, S3]
                                                        }
                                          , post_vote => make_post_vote(Ref1)
                                          , strategy => {all, 100}
                                          })),
       ct:sleep(200),
       ?tp(test_go, #{}),
       ?assertNot(classy_vote:test_wait_conclude(ID)),
       verify_no_votes(Nodes),
       Nodes
     end,
     [ fun classy_ct:no_unexpected_events/1
     , fun events_on_all_sites/1
     , {"rollback events",
        fun([_N1, N2, N3], Trace) ->
            ?assertMatch(
               [ #{ref := Ref1}
               ],
               ?of_node(N2, ?of_kind(classy_test_vote_rollback, Trace))),
            ?assertMatch(
               [ #{ref := Ref1}
               ],
               ?of_node(N3, ?of_kind(classy_test_vote_rollback, Trace))),
            ?assertMatch(
               [],
               ?of_kind(classy_test_vote_commit, Trace)),
            ?assertMatch(
               [#{ref := Ref1, result := false}],
               ?of_kind(classy_test_post_vote, Trace))
        end}
     | classy_vote:trace_props()
     ]).

%% Verify that restart of the coordinator during vote leads to abort
t_403_vote_coord_restart(_) ->
  S1 = <<"s1">>,
  S2 = <<"s2">>,
  S3 = <<"s3">>,
  Ref1 = vote1,
  ?check_trace(
     #{timetrap => ?timetrap},
     begin
       N1 = create_start_site(S1, #{}),
       N2 = create_start_site(S2, #{}),
       N3 = create_start_site(S3, #{}),
       Nodes = [N1, N2, N3],
       join(S2, S1),
       join(S3, S1),
       ?force_ordering(
          #{?snk_kind := test_go},
          #{?snk_kind := classy_test_vote_prep, for_real := true}),
       {ok, ID} = ?ON(S1,
                      classy_vote:create(#{ tag => Ref1
                                          , actions => #{ S => make_vote(true, true, Ref1, 1) ||
                                                          S <- [S2, S3]
                                                        }
                                          , post_vote => make_post_vote(Ref1)
                                          , strategy => {all, 10_000}
                                          })),
       stop_site(S1),
       ok = restart_site(S1),
       ?tp(notice, test_go, #{}),
       ?assertNot(classy_vote:test_wait_conclude(ID)),
       verify_no_votes(Nodes),
       Nodes
     end,
     [ fun classy_ct:no_unexpected_events/1
     , fun events_on_all_sites/1
     , {"rollback events",
        fun([_N1, N2, N3], Trace) ->
            ?assertMatch(
               [ #{ref := Ref1}
               ],
               ?of_node(N2, ?of_kind(classy_test_vote_rollback, Trace))),
            ?assertMatch(
               [ #{ref := Ref1}
               ],
               ?of_node(N3, ?of_kind(classy_test_vote_rollback, Trace))),
            ?assertMatch(
               [],
               ?of_kind(classy_test_vote_commit, Trace)),
            ?assertMatch(
               [#{ref := Ref1, result := false}],
               ?of_kind(classy_test_post_vote, Trace))
        end}
     | classy_vote:trace_props()
     ]).

%% Verify that restart of a participant during vote leads to abort
t_404_vote_part_restart(_) ->
  S1 = <<"s1">>,
  S2 = <<"s2">>,
  S3 = <<"s3">>,
  Ref1 = vote1,
  Ref2 = vote2,
  ?check_trace(
     #{timetrap => ?timetrap},
     begin
       N1 = create_start_site(S1, #{}),
       N2 = create_start_site(S2, #{}),
       N3 = create_start_site(S3, #{}),
       Nodes = [N1, N2, N3],
       join(S2, S1),
       join(S3, S1),
       %% Case 1: participant restarts *after* establishing vote
       %% request in the DB:
       ?force_ordering(
          #{?snk_kind := test_go1},
          #{ ?snk_kind := classy_test_vote_prep
           , for_real := true
           , ?snk_meta := #{node := N3}
           }),
       {ok, ID1} = ?ON(S1,
                       classy_vote:create(#{ tag => Ref1
                                           , actions => #{ S => make_vote(true, true, Ref1, 1) ||
                                                          S <- [S2, S3]
                                                         }
                                           , post_vote => make_post_vote(Ref1)
                                           , strategy => {all, 1_000}
                                           })),
       %% Make sure vote request is recorded in the DB:
       ?block_until(
          #{?snk_kind := ?classy_vote_part_established, id := ID1}),
       stop_site(S3),
       ?tp(notice, test_go1, #{}),
       ok = restart_site(S3),
       ?assertNot(classy_vote:test_wait_conclude(ID1)),
       verify_no_votes(Nodes),
       %% Case 2: participant restarts *before* recording the vote
       %% request into the DB. Flow should conclude without that
       %% participant.
       ?force_ordering(
          #{?snk_kind := test_go2},
          #{ ?snk_kind := ?classy_vote_part_recv
           , tag := Ref2
           , ?snk_meta := #{node := N3}
           }),
       {ok, ID2} = ?ON(S1,
                       classy_vote:create(#{ tag => Ref2
                                           , actions => #{ S => make_vote(true, true, Ref2, 1) ||
                                                          S <- [S2, S3]
                                                         }
                                           , post_vote => make_post_vote(Ref2)
                                           , strategy => {all, 1_000}
                                           })),
       stop_site(S3),
       ?tp(notice, test_go2, #{}),
       ok = restart_site(S3),
       ?assertNot(classy_vote:test_wait_conclude(ID2)),
       verify_no_votes(Nodes),
       Nodes
     end,
     [ fun classy_ct:no_unexpected_events/1
     , fun events_on_all_sites/1
     , {"rollback events",
        fun([_N1, N2, N3], Trace) ->
            ?assertMatch(
               [ #{ref := Ref1}
               , #{ref := Ref2}
               ],
               ?of_node(N2, ?of_kind(classy_test_vote_rollback, Trace))),
            ?assertMatch(
               [ #{ref := Ref1}
               ],
               ?of_node(N3, ?of_kind(classy_test_vote_rollback, Trace))),
            ?assertMatch(
               [],
               ?of_kind(classy_test_vote_commit, Trace)),
            ?assertMatch(
               [ #{ref := Ref1, result := false}
               , #{ref := Ref2, result := false}
               ],
               ?of_kind(classy_test_post_vote, Trace))
        end}
     | classy_vote:trace_props()
     ]).

%% Verify normal 2PC flow
t_410_vote_commit(_) ->
  S1 = <<"s1">>,
  S2 = <<"s2">>,
  S3 = <<"s3">>,
  Ref1 = vote1,
  ?check_trace(
     #{timetrap => ?timetrap},
     begin
       N1 = create_start_site(S1, #{}),
       N2 = create_start_site(S2, #{}),
       N3 = create_start_site(S3, #{}),
       Nodes = [N1, N2, N3],
       join(S2, S1),
       join(S3, S1),
       %% Vote stage fails:
       {ok, ID3} = ?ON(S1,
                       classy_vote:create(#{ tag => Ref1
                                           , actions => #{ S2 => make_vote(true, true, Ref1, 2)
                                                         , S3 => make_vote(true, true, Ref1, 1)
                                                         }
                                           , post_vote => make_post_vote(Ref1)
                                           })),
       ?assert(classy_vote:test_wait_conclude(ID3)),
       verify_no_votes(Nodes),
       Nodes
     end,
     [ fun classy_ct:no_unexpected_events/1
     , fun events_on_all_sites/1
     , {"commit events",
        fun([_N1, N2, N3], Trace) ->
            ?assertMatch(
               [ #{step := 1, ref := Ref1}
               , #{step := 2, ref := Ref1}
               ],
               ?of_node(N2, ?of_kind(classy_test_vote_commit, Trace))),
            ?assertMatch(
               [ #{step := 1, ref := Ref1}
               ],
               ?of_node(N3, ?of_kind(classy_test_vote_commit, Trace))),
            ?assertMatch(
               [#{ref := Ref1, result := true}],
               ?of_kind(classy_test_post_vote, Trace))
        end}
     | classy_vote:trace_props()
     ]).

%% Verify that commit flows finish after node restart:
t_411_commit_actions_after_restart(_) ->
  S1 = <<"s1">>,
  S2 = <<"s2">>,
  Ref1 = vote1,
  Sites = [S1, S2],
  ?check_trace(
     #{timetrap => ?timetrap},
     begin
       N1 = create_start_site(S1, #{peer => #{shutdown => halt}}),
       N2 = create_start_site(S2, #{peer => #{shutdown => halt}}),
       Nodes = [N1, N2],
       join(S2, S1),
       %% Make sure post commit actions are delayed:
       ?force_ordering(
          #{?snk_kind := test_go},
          #{?snk_kind := K} when K =:= ?classy_vote_part_perform_action;
                                 K =:= ?classy_vote_coord_post_actions),
       {ok, ID} = ?ON(S1,
                      classy_vote:create(#{ tag => Ref1
                                          , actions => #{S2 => make_vote(true, true, Ref1, 1)}
                                          , post_vote => make_post_vote(Ref1)
                                          })),
       ?block_until(#{?snk_kind := ?classy_vote_coord_commit, id := ID}),
       ?block_until(#{?snk_kind := ?classy_vote_part_stage, to := 2, id := ID}),
       %% Restart sites:
       [familiar:kill_site({get_cluster(), S}) || S <- Sites],
       ?tp(notice, test_go, #{}),
       [ok = restart_site(S) || S <- Sites],
       ?assert(classy_vote:test_wait_conclude(ID)),
       verify_no_votes(Nodes),
       ct:sleep(1000),
       {ID, Nodes}
     end,
     [ fun events_on_all_sites/1
     , {"commit events",
        fun({_ID, [_N1, N2]}, Trace) ->
            ?assertMatch(
               [ #{?snk_kind := test_go}
               , #{ ?snk_kind := classy_test_vote_commit
                  , step      := 1
                  , ref       := Ref1
                  , ?snk_meta := #{node := N2}
                  }
               ],
               ?of_kind([classy_test_vote_commit, test_go], Trace))
        end}
     , {"post vote events",
        fun(Trace) ->
            ?assertMatch(
               [ #{ref := Ref1, result := true}
               ],
               ?of_kind(classy_test_post_vote, Trace))
        end}
     , {"participant stages",
        fun({ID, [_N1, _N2]}, Trace0) ->
            Trace = lists:filter(
                      fun(#{?snk_kind := test_go}) -> true;
                         (#{?snk_kind := classy_test_vote_commit}) -> true;
                         (#{?snk_kind := ?classy_vote_part_stage, id := I}) when I =:= ID -> true;
                         (_) -> false
                      end,
                      Trace0),
            ?assertMatch(
               [ #{from := 0, to := 0} %% Enter prepare
               , #{from := 0, to := 1} %% Enter wait outcome
               , #{from := 1, to := 2} %% Received outcome; enter commit
               , #{?snk_kind := test_go} %% Restarted
               , #{from := 2, to := 2} %% Restored state into commit stage
               , #{?snk_kind := classy_test_vote_commit}
               ],
               Trace)
        end}
     | classy_vote:trace_props()
     ]).

%% Verify that failed commit flows are retried after node restart.
t_412_commit_action_crash(_) ->
  S1 = <<"s1">>,
  S2 = <<"s2">>,
  Ref1 = vote1,
  Sites = [S1, S2],
  ?check_trace(
     #{timetrap => ?timetrap},
     begin
       N1 = create_start_site(S1, #{}),
       N2 = create_start_site(S2, #{}),
       Nodes = [N1, N2],
       join(S2, S1),
       %% Inject failures into the commit flows:
       InjErr1 = ?inject_crash(
                    #{?snk_kind := classy_test_vote_commit, step := 2, ref := Ref1},
                    snabbkaffe_nemesis:always_crash()),
       InjErr2 = ?inject_crash(
                    #{?snk_kind := classy_test_post_vote, ref := Ref1},
                    snabbkaffe_nemesis:always_crash()),
       %% Start vote:
       {ok, ID} = ?ON(S1,
                      classy_vote:create(#{ tag => Ref1
                                          , actions => #{S2 => make_vote(true, true, Ref1, 3)}
                                          , post_vote => make_post_vote(Ref1)
                                          , on_fail => make_vote_on_fail(Ref1)
                                          })),
       %% Wait until failures are detected:
       ?block_until(#{?snk_kind := classy_test_vote_on_fail, id := ID, stage := coord_post_vote}),
       %% Participant:
       ?block_until(#{?snk_kind := classy_test_vote_on_fail, id := ID, stage := I} when is_integer(I)),
       %% Restart sites:
       [stop_site(S) || S <- Sites],
       snabbkaffe_nemesis:fix_crash(InjErr1),
       snabbkaffe_nemesis:fix_crash(InjErr2),
       ?tp(notice, test_restarted, #{}),
       [ok = restart_site(S) || S <- Sites],
       ?assert(classy_vote:test_wait_conclude(ID)),
       verify_no_votes(Nodes),
       {Nodes, ID}
     end,
     [ fun classy_ct:no_unexpected_events/1
     , fun events_on_all_sites/1
     , {"coordinator history",
        fun({[N1, _N2], ID}, Trace) ->
            %% Filter events:
            L = [I || #{?snk_kind := Kind, id := ID1, ?snk_meta := #{node := Node}} = I <- Trace,
                      ID =:= ID1,
                      Node =:= N1,
                      Kind =:= ?classy_vote_coord_stage orelse Kind =:= classy_test_post_vote orelse Kind =:= classy_test_vote_on_fail],
            ?assertMatch(
               [ #{from := 0, to := 0} %% Enter vote
               , #{from := 0, to := 10} %% Enter commit
               , #{?snk_kind := classy_test_vote_on_fail, tag := Ref1, id := _, reason :=_ }
                 %% Restarted
               , #{from := 10, to := 10} %% Re-enter commit
               , #{?snk_kind := classy_test_post_vote, ref := Ref1}
               ],
               L)
        end}
     , {"participant history",
        fun({[_N1, N2], ID}, Trace0) ->
            Trace = lists:filter(
                      fun(#{?snk_kind := classy_test_vote_commit}) -> true;
                         (#{?snk_kind := classy_test_vote_on_fail}) -> true;
                         (#{?snk_kind := ?classy_vote_part_stage, id := I}) when I =:= ID -> true;
                         (_) -> false
                      end,
                      ?of_node(N2, Trace0)),
            ?assertMatch(
               [ #{from := 0, to := 0} %% Enter prepare
               , #{from := 0, to := 1} %% Enter wait outcome
               , #{from := 1, to := 2} %% Received outcome; enter commit
               , #{?snk_kind := classy_test_vote_commit, ref := Ref1, step := 1}
               , #{?snk_kind := classy_test_vote_on_fail, tag := Ref1, reason := _, id := _}
                 %% Restarted
               , #{from := 2, to := 2} %% Restored state into commit stage
               , #{?snk_kind := classy_test_vote_commit, ref := Ref1, step := 2}
               , #{?snk_kind := classy_test_vote_commit, ref := Ref1, step := 3}
               ],
               Trace)
        end}
     | classy_vote:trace_props()
     ]).

%% Verify classy_vote:ls_votes functions (implicitly verify `classy_vote:fold_ongoing')
t_413_fold_votes(_) ->
  S1 = <<"s1">>,
  Ref1 = vote1,
  Ref2 = vote2,
  ?check_trace(
     #{timetrap => ?timetrap},
     begin
       _N1 = create_start_site(S1, #{peer => #{shutdown => halt}}),
       ?block_until(#{?snk_kind := ?classy_enter_run_level, level := ready}),
       %% Make sure votes hang long enough for us to inspect them:
       ?force_ordering(
          #{?snk_kind := test_go},
          #{?snk_kind := K} when K =:= classy_test_vote_commit;
                                 K =:= classy_test_post_vote),
       {ok, _ID1} = ?ON(S1,
                       classy_vote:create(#{ tag => Ref1
                                           , actions => #{S1 => make_vote(true, true, Ref1, 1)}
                                           , post_vote => make_post_vote(Ref1)
                                           })),
       {ok, _ID2} = ?ON(S1,
                        classy_vote:create(#{ tag => Ref2
                                            , actions => #{S1 => make_vote(true, true, Ref2, 1)}
                                            , post_vote => make_post_vote(Ref2)
                                            })),
       ct:sleep(100),
       ?assertMatch(
          [ #{ id := _
             , tag := Ref1
             , role := participant
             , coordinator := <<"s1">>
             }
          , #{ id := _
             , tag := Ref1
             , role := coordinator
             , start_time := _
             , participants := [<<"s1">>]
             }
          ],
          ?ON(S1, lists:sort(classy_vote:ls_votes(Ref1)))),
       ?assertMatch(
          [ #{ id := _
             , tag := Ref2
             , role := participant
             , coordinator := <<"s1">>
             }
          , #{ id := _
             , tag := Ref2
             , role := coordinator
             , start_time := _
             , participants := [<<"s1">>]
             }
          ],
          ?ON(S1, lists:sort(classy_vote:ls_votes(Ref2)))),
       ?assertMatch(
          [ #{ id := _
             , tag := Ref1
             , role := participant
             , coordinator := <<"s1">>
             }
          , #{ id := _
             , tag := Ref2
             , role := participant
             , coordinator := <<"s1">>
             }
          , #{ id := _
             , tag := Ref1
             , role := coordinator
             , start_time := _
             , participants := [<<"s1">>]
             }
          , #{ id := _
             , tag := Ref2
             , role := coordinator
             , start_time := _
             , participants := [<<"s1">>]
             }
          ],
          ?ON(S1, lists:sort(classy_vote:ls_votes()))),
       ok
     end,
     [ fun classy_ct:no_unexpected_events/1
     , fun events_on_all_sites/1
     ]).

%% Verify basic functioning of classy_vote:rm API.
t_413_force_rm(_) ->
  S1 = <<"s1">>,
  Ref1 = vote1,
  Ref2 = vote2,
  ?check_trace(
     #{timetrap => ?timetrap},
     begin
       _N1 = create_start_site(S1, #{peer => #{shutdown => halt}}),
       ?block_until(#{?snk_kind := ?classy_enter_run_level, level := quorum}),
       %% Make sure votes hang long enough for us to inspect them:
       ?force_ordering(
          #{?snk_kind := test_go},
          #{?snk_kind := K} when K =:= classy_test_vote_commit;
                                 K =:= classy_test_post_vote),
       {ok, ID1} = ?ON(S1,
                       classy_vote:create(#{ tag => Ref1
                                           , actions => #{S1 => make_vote(true, true, Ref1, 1)}
                                           , post_vote => make_post_vote(Ref1)
                                           })),
       {ok, ID2} = ?ON(S1,
                       classy_vote:create(#{ tag => Ref2
                                           , actions => #{S1 => make_vote(true, true, Ref2, 1)}
                                           , post_vote => make_post_vote(Ref2)
                                           })),
       ct:sleep(100),
       %% Verify that votes were created and are currently waiting:
       ?assertMatch(
          [ #{ id := ID1
             , tag := Ref1
             , role := participant
             }
          , #{ id := ID2
             , tag := Ref2
             , role := participant
             }
          , #{ id := ID1
             , tag := Ref1
             , role := coordinator
             }
          , #{ id := ID2
             , tag := Ref2
             , role := coordinator
             }
          ],
          ?ON(S1, lists:sort(classy_vote:ls_votes()))),
       %% 1. Delete participant only:
       ?assertMatch(
          ok,
          ?ON(S1, classy_vote:rm(participant, Ref1, ID1))),
       ?assertMatch(
          [ #{ id := ID1
             , tag := Ref1
             , role := coordinator
             }
          ],
          ?ON(S1, lists:sort(classy_vote:ls_votes(Ref1)))),
       %% 2. Delete coordinator only:
       ?assertMatch(
          ok,
          ?ON(S1, classy_vote:rm(coordinator, Ref2, ID2))),
       ?assertMatch(
          [ #{ id := ID2
             , tag := Ref2
             , role := participant
             }
          ],
          ?ON(S1, lists:sort(classy_vote:ls_votes(Ref2)))),
       %% 3. Delete all:
       ?assertMatch(
          ok,
          ?ON(S1, classy_vote:rm(all, Ref1, ID1))),
       ?assertMatch(
          ok,
          ?ON(S1, classy_vote:rm(all, Ref2, ID2))),
       ?assertMatch(
          [],
          ?ON(S1, classy_vote:ls_votes()))
     end,
     [ fun classy_ct:no_unexpected_events/1
     , fun events_on_all_sites/1
     ]).

%% This testcase validates CRUD operations with the site metadata.
t_500_metadata_crud(_) ->
  S1 = ~"s1",
  S2 = ~"s2",
  Sites = [S1, S2],
  ?check_trace(
     #{timetrap => ?timetrap},
     begin
       %% 0. Check that run_level returns `stopped' when classy is stopped (it's not running on the ct node):
       ?assertEqual(?classy_rl_stopped, classy:run_level()),
       %% Setup:
       N1 = create_start_site(S1, #{}),
       N2 = create_start_site(S2, #{}),
       {ok, Cluster} = ?ON(S1, classy:the_cluster()),
       join(S2, S1),
       %% 1. Update values on S1:
       {ok, SRef1} = snabbkaffe:subscribe(
                       ?match_event(#{?snk_kind := test_update_meta, site := S1, bar := _}),
                       2,
                       infinity),
       ?assertMatch(ok, ?ON(S1, classy_site_metadata:c_set(foo, bar))),
       ?assertMatch(ok, ?ON(S1, classy_site_metadata:c_set(bar, baz))),
       ?assertEqual(
          {ok, #{foo => bar, bar => baz}},
          ?ON(S1, classy_site_metadata:c_get_all())),
       ?assertEqual(
          [bar],
          ?ON(S1, classy_site_metadata:c_lookup(foo))),
       %% Both nodes should run the hook:
       {ok, Events1} = snabbkaffe:receive_events(SRef1),
       ?assertMatch(
          [[_], [_]],
          [?of_node(N1, Events1), ?of_node(N2, Events1)]),
       %% Now metadata should be cached on both sites:
       check_metadata({ok, #{foo => bar, bar => baz}}, S1, Sites),
       %% Metadata of unknown site should be undefined:
       ?assertEqual(
          undefined,
          ?ON(S1, classy:get_meta(~"bad"))),
       %% 2. Try to delete a value:
       {ok, SRef2} = snabbkaffe:subscribe(
                       ?match_event(#{?snk_kind := test_update_meta, site := S1, bar := _}),
                       2,
                       infinity),
       ?assertMatch(ok, ?ON(S1, classy_site_metadata:c_delete(foo))),
       {ok, Events2} = snabbkaffe:receive_events(SRef2),
       ?assertMatch(
          [[_], [_]],
          [?of_node(N1, Events2), ?of_node(N2, Events2)]),
       %% Now metadata should be cached on both sites:
       check_metadata({ok, #{bar => baz}}, S1, Sites),
       %% 3. Restart S1. Metadata should be preserved:
       stop_site(S1),
       ?block_until(#{?snk_kind := classy_peer_disconnected, site := S1}),
       check_metadata({ok, #{bar => baz}}, S1, [S2]),
       ?wait_async_action(
          restart_site(S1),
          #{?snk_kind := classy_peer_connected, site := S1}),
       check_metadata({ok, #{bar => baz}}, S1, Sites),
       %% 4. Atomic operations
       ?assertEqual(
          {ok, [1]},
          ?ON(S1, classy_site_metadata:c_atomically([{d, bar}, {w, foo, foo}, {w, baz, baz}, {then, 1}]))),
       ?assertEqual(
          {ok, #{foo => foo, baz => baz}},
          ?ON(S1, classy_site_metadata:c_get_all())),
       check_metadata({ok, #{foo => foo, baz => baz}}, S1, Sites),
       %% 5. S1 leaves. Its metadata should be reset (as creates a new cluster):
       ?assertMatch(
          ok,
          ?ON(S1, classy:kick_site(S1, leave))),
       ?retry(100, 100,
              ?assertEqual(
                 {ok, #{}},
                 ?ON(S1, classy_site_metadata:c_get_all()))),
       %% S2 should delete S1's metadata:
       ?retry(100, 100,
              ?assertEqual(
                 undefined,
                 ?ON(S2, classy:get_meta(S1)))),
       %% But data is not gone, it can be accessed by specifying cluster explicitly:
       ?assertEqual(
          #{foo => foo, baz => baz},
          ?ON(S1, classy_site_metadata:c_get_all(Cluster)))
     end,
     [fun classy_ct:no_unexpected_events/1]).

%% This testcase verifies that classy properly updates site and node sets when site metadata changes.
t_510_metadata_classify(_) ->
  S1 = ~"s1",
  S2 = ~"s2",
  Sites = [S1, S2],
  ?check_trace(
     #{timetrap => ?timetrap},
     begin
       %% Setup:
       N1 = create_start_site(S1, #{}),
       N2 = create_start_site(S2, #{}),
       join(S2, S1),
       {ok, Cluster} = ?ON(S1, classy:the_cluster()),

       %% 1. Update metadata, wait for propagation:
       ?ON(S1, classy_site_metadata:c_set(foo, bar)),
       ?ON(S1, classy_site_metadata:c_set(bar, baz)),

       ?block_until(#{?snk_kind := test_update_meta, site := S1, ?snk_meta := #{node := N2}}),
       ct:sleep(1000),
       %% 2. Verify site sets:
       ?assertEqual(
          [[S1], [S1]],
          [?ON(I, classy:sites(foo)) || I <- Sites]),
       ?assertEqual(
          [[S1], [S1]],
          [?ON(I, classy:sites(bar)) || I <- Sites]),
       %% Verify node sets:
       ?assertEqual(
          [[N1], [N1]],
          [?ON(I, classy:nodes(foo)) || I <- Sites]),
       ?assertEqual(
          [[N1], [N1]],
          [?ON(I, classy:nodes(bar)) || I <- Sites]),
       %% 3. Shut down S1, it should remain in the sets:
       ?wait_async_action(
          stop_site(S1),
          #{?snk_kind := classy_peer_disconnected, site := S1}),
       ct:sleep(10),
       ?assertEqual([S1], ?ON(S2, classy:sites(foo))),
       ?assertEqual([S1], ?ON(S2, classy:sites(bar))),
       %% 4. Kick S1, it should disappear from the sets
       ?assertMatch(
          ok,
          ?ON(S2, classy:kick_site(S1, leave))),
       wait_site_kicked([S2], Cluster, S1),
       ?retry(100, 10,
              begin
                ?assertEqual([], ?ON(S2, classy:sites(foo))),
                ?assertEqual([], ?ON(S2, classy:sites(bar)))
              end)
     end,
     [fun classy_ct:no_unexpected_events/1]).

t_600_fallback(_) ->
  S1 = ~"s1",
  S2 = ~"s2",
  ?check_trace(
     #{timetrap => ?timetrap},
     begin
       %% Setup: classy application on S1 is stopped to emulate a node
       %% that is not classy-aware:
       N1 = create_start_site(S1, #{}),
       N2 = create_start_site(S2, #{}),
       {ok, Cluster} = ?ON(S1, classy:the_cluster()),
       ?ON(S1, classy_site_metadata:c_set(via_fallback, false)),
       ?ON(S1,
           begin
             ok = application:stop(classy),
             meck:new(classy_node, [no_history, no_link])
           end),
       %% 1. Verify unhappy cases where fallback fails.
       %%
       %% 1.1 Hooks are not set up; no fallback
       ?assertMatch(
          {error, invalid_target_node},
          ?ON(S2, classy:join_node(N1, join))),
       %% 1.2 Fallback peers return different clusters:
       ?ON(S2,
           begin
             classy:fallback_get_meta(
               fun(Node, Acc) ->
                   Acc#{added_by_hook => Node}
               end,
               0),
             classy:fallback_get_peer_nodes(
               fun(_) ->
                   {ok, ['badnode@badhost1', 'badnode@badhost2']}
               end)
           end),
       Hooks1 = ?ON(S2,
                    [ classy:fallback_get_site(
                        fun(N) ->
                            case N of
                              N1 -> {ok, S1};
                              N2 -> {ok, S2};
                              _ -> {ok, atom_to_binary(N)}
                            end
                        end)
                    , classy:fallback_get_cluster(
                        fun(_) ->
                            {ok, rand:bytes(16)}
                        end)
                    ]),
       ?assertMatch(
          {error, {inconsistent_cluster_fallback, _}},
          ?ON(S2, classy:join_node(N1, join))),
       ?ON(S2, [classy_hook:unhook(I) || I <- Hooks1]),
       %% 1.3 Hello custom data returns an error:
       Hooks2 = ?ON(S2,
                    [ classy:fallback_get_site(
                        fun(N) ->
                            case N of
                              N1 -> {ok, S1};
                              N2 -> {ok, S2};
                              _ -> undefined
                            end
                        end)
                    , classy:fallback_get_cluster(
                        fun(_) ->
                            {ok, Cluster}
                        end)
                    , classy:fallback_hello_custom_data(
                        fun(Node) ->
                            {error, notmyday}
                        end,
                        0)
                    ]),
       ?assertMatch(
          {error, notmyday},
          ?ON(S2, classy:join_node(N1, join))),
       ?ON(S2, [classy_hook:unhook(I) || I <- Hooks2]),
       %% 2. Fix the fallback, so all nodes report the same cluster,
       %% and bad nodes don't report site ID:
       ?ON(S2,
           begin
             classy:fallback_get_site(
               fun(N) ->
                   case N of
                     N1 -> {ok, S1};
                     N2 -> {ok, S2};
                     _ -> undefined
                   end
               end),
             classy:fallback_get_cluster(
               fun(_) ->
                   {ok, Cluster}
               end),
             classy:fallback_hello_custom_data(
               fun(Node) ->
                   {ok, #{custom_data => Node}}
               end,
               0)
           end),
       %% Verify fallback hello message:
       ?assertMatch(
          #{site := S1, cluster := _, mem_data := _, custom_data := N1},
          ?ON(S2, classy_node:hello(N1))),
       ?assertMatch(
          ok,
          ?ON(S2, classy:join_node(N1, join))),
       ct:sleep(100),
       %% Verify membership data:
       ?assertMatch(
          #{{Cluster, S2} :=
              #{ S1 := #{mem := true, host := N1, info := #{via_fallback := true, added_by_hook := N1}}
               , S2 := #{mem := true, host := N2}
               }},
          ?ON(S2, classy_membership:dump_values())),
       %% 3. Restart S1:
       stop_site(S1),
       restart_site(S1),
       [?ON(I, classy_site_metadata:c_set(via_fallback, false)) || I <- [S1, S2]],
       ct:sleep(2000),
       [?assertMatch(
           #{{Cluster, I} :=
               #{ S1 := #{mem := true, host := N1, info := #{via_fallback := false}}
                , S2 := #{mem := true, host := N2, info := #{via_fallback := false}}
                }},
           ?ON(I, classy_membership:dump_values()))
        || I <- [S1, S2]]
     end,
     [fun classy_ct:no_unexpected_events/1]).

%% This testcase simulates situation when a classy node joins to a
%% cluster consisting of both classy and non-classy nodes:
t_610_fallback_mixed(_) ->
  S1 = ~"s1",
  S2 = ~"s2",
  S3 = ~"s3",
  ?check_trace(
     #{timetrap => ?timetrap},
     begin
       %% Setup: initially, N1 and N2 form a cluster. N3 will later
       %% join to N1, while N1 doesn't run classy application (imitate
       %% old node). N2 will be running classy, to emulate partial
       %% upgrade.
       N1 = create_start_site(S1, #{}),
       N2 = create_start_site(S2, #{}),
       N3 = create_start_site(S3, #{}),
       {ok, Cluster} = ?ON(S1, classy:the_cluster()),
       ?assertMatch(ok, ?ON(S2, classy:join_node(N1, join))),
       wait_site_joined([S1, S2], Cluster, S2),
       ?ON(S1, classy_site_metadata:c_set(via_fallback, false)),
       ?ON(S2, classy_site_metadata:c_set(via_fallback, false)),

       ?ON(S1,
           begin
             ok = application:stop(classy),
             meck:new(classy_node, [no_history, no_link])
           end),
       %% 1. Verify that initially hello fails:
       ?assertMatch(
          {error, invalid_target_node},
          ?ON(S3, classy:join_node(N1, join))),
       %% 2. Set up fallback hooks and rejoin:
       ?ON(S3,
           begin
             classy:fallback_get_site(
               fun(N) ->
                   case N of
                     N1 -> {ok, S1};
                     N2 -> {ok, S2}
                   end
               end),
             classy:fallback_get_cluster(
               fun(_) ->
                   {ok, Cluster}
               end),
             classy:fallback_get_peer_nodes(
               fun(N) when N =:= N1 ->
                   {ok, [N1, N2]}
               end)
           end),
       ?assertMatch(
          ok,
          ?ON(S3, classy:join_node(N1, join))),
       %% 3. Since S3 is up and running, S1 should receive real data
       %% from it, and states should converge. Temporary data written
       %% by fallback should disappear.
       wait_site_joined([S2, S3], Cluster, S3),
       ct:sleep(1000),
       Dump = fun(Site) ->
                  ?ON(Site,
                      begin
                        #{{Cluster, Site} := Val} = classy_membership:dump_values(),
                        Val
                      end)
              end,
       ?assertEqual(Dump(S2), Dump(S3)),
       %% 4. Restart S1. It should update its information normally,
       %% and all sites should be in sync:
       stop_site(S1),
       ok = restart_site(S1),
       ct:sleep(1000),
       ?assertMatch(
          #{ S1 := #{mem := true, host := N1, info := #{via_fallback := false}, liveness := _}
           , S2 := #{mem := true, host := N2, info := #{via_fallback := false}, liveness := _}
           , S3 := #{mem := true, host := N3, liveness := _}
           },
          Dump(S1)),
       ?retry(100, 10_0,
              begin
                ?assertEqual(Dump(S1), Dump(S2)),
                ?assertEqual(Dump(S2), Dump(S3))
              end)
     end,
     [fun classy_ct:no_unexpected_events/1]).

check_metadata(Expected, Target, Sites) ->
  ?retry(100, 100,
         ?assertEqual(
            [Expected || _ <- Sites],
            [?ON(I, classy:get_meta(Target)) || I <- Sites],
            Sites)).

%% This function fails if `Site' reports any site that must be stopped
%% according to the spec as running.
no_stopped_nodes_reported_as_running(Site, #{sites := Sites}) ->
  StoppedNodes = maps:fold(
                   fun(Peer, #{running := Running}, Acc) ->
                       case Running of
                         false ->
                           case fuzz_node_name(Peer) of
                             {ok, Node} -> [Node | Acc];
                             undefined  -> Acc
                           end;
                         true  -> Acc
                       end
                   end,
                   [],
                   Sites),
  Running = classy_test_fuzzer:call(Site, classy, nodes, [running]),
  ?assertMatch(
     Running,
     Running -- StoppedNodes,
     #{ msg => stopped_node_is_reported_as_running
      , on_site => Site
      , sites => Sites
      }).

%%================================================================================
%% Trace specs
%%================================================================================

events_on_all_sites(Trace) ->
  Sites = ?projection(local, ?of_kind(classy_create_new_site, Trace)),
  lists:foreach(
    fun(Site) ->
        ?assertMatch(
           {_, _},
           site_events(Site, Trace))
    end,
    Sites).

%% Verify sequence of site events, return the last event and the number of site events
site_events(Site, Trace) ->
  lists:foldl(
    fun(Event, {NEvents, PrevEvent}) ->
        case site_of_event(Event) of
          Site ->
            {NEvents + 1, validate_site_event(PrevEvent, Event)};
          _ ->
            {NEvents, PrevEvent}
        end
    end,
    {0, undefined},
    Trace).

%%    Ignore the following events:
validate_site_event(Prev, #{?snk_kind := Kind}) when
    Kind =:= classy_member_join;
    Kind =:= classy_member_leave;
    Kind =:= classy_init_clustering;
    Kind =:= classy_peer_up;
    Kind =:= classy_peer_down ->
  Prev;
%%    Site creation:
validate_site_event(undefined,
                    #{?snk_kind := classy_create_new_site} = E) ->
  E;
validate_site_event(#{?snk_kind := classy_create_new_site},
                    #{?snk_kind := ?classy_enter_run_level, n := 1} = E) ->
  E;
validate_site_event(#{?snk_kind := classy_create_new_site},
                    #{?snk_kind := classy_create_new_cluster} = E) ->
  E;
%%    Run level change:
validate_site_event(#{?snk_kind := K0, n := L0},
                    #{?snk_kind := K1, n := L1} = E) when
    (K0 =:= ?classy_leave_run_level orelse K0 =:= ?classy_enter_run_level),
    (K1 =:= ?classy_leave_run_level orelse K1 =:= ?classy_enter_run_level) ->
  case {K0, K1} of
    {?classy_enter_run_level, ?classy_enter_run_level} when L1 =:= L0 + 1 ->
      ok;
    {?classy_leave_run_level, ?classy_leave_run_level} when L1 =:= L0 - 1 ->
      ok;
    _ when L1 =:= L0, K0 =/= K1 ->
      %% Leave followed by enter or vice versa:
      ok;
    _ ->
      error({unexpected_run_level_change, K0, L0, K1, L1})
  end,
  E;
%%   Change of the cluster:
validate_site_event(#{?snk_kind := ?classy_leave_run_level, n := 1},
                    #{?snk_kind := classy_kicked_from_cluster} = E) ->
  E;
validate_site_event(#{?snk_kind := classy_kicked_from_cluster},
                    #{?snk_kind := classy_joined_cluster} = E) ->
  E;
validate_site_event(#{?snk_kind := classy_kicked_from_cluster},
                    #{?snk_kind := classy_create_new_cluster} = E) ->
  E;
validate_site_event(#{?snk_kind := classy_joined_cluster},
                    #{?snk_kind := ?classy_enter_run_level, n := 1} = E) ->
  E;
validate_site_event(#{?snk_kind := classy_create_new_cluster},
                    #{?snk_kind := ?classy_enter_run_level, n := 1} = E) ->
  E;
%%   Abrupt stop:
validate_site_event(_,
                    #{?snk_kind := familiar_peer_stop} = E) ->
  E;
validate_site_event(#{?snk_kind := familiar_peer_stop},
                    #{?snk_kind := ?classy_enter_run_level, n := 1} = E) ->
  E.

site_of_event(#{?snk_kind := Kind, local := Site}) when
    Kind =:= classy_create_new_site;
    Kind =:= classy_create_new_cluster;
    Kind =:= classy_member_join;
    Kind =:= classy_member_leave;
    Kind =:= classy_joined_cluster;
    Kind =:= classy_kicked_from_cluster;
    Kind =:= ?classy_enter_run_level;
    Kind =:= ?classy_leave_run_level;
    Kind =:= classy_init_clustering ->
  Site;
site_of_event(#{?snk_kind := Kind, ?snk_meta := #{local := Site}}) when
    Kind =:= classy_peer_up;
    Kind =:= classy_peer_down ->
  Site;
site_of_event(#{?snk_kind := familiar_peer_stop, site := Site}) ->
  Site;
site_of_event(_) ->
  undefined.

%%================================================================================
%% Internal functions
%%================================================================================

init_per_suite(Cfg) ->
  Cfg.

end_per_suite(Cfg) ->
  Cfg.

next_state(_S, _Ret, Call) ->
  error({unknown_call, Call}).

init_per_testcase(TC, Cfg) ->
  logger:notice(asciiart:visible($%, "Starting ~p", [TC])),
  ok = classy_ct:create_cluster(TC),
  put(classy_SUITE_cluster, {ok, TC}),
  Cfg.

end_per_testcase(TC, Cfg) ->
  Success = case proplists:get_value(tc_status, Cfg) of
              ok -> true;
              _  -> false
            end,
  _ = familiar:stop_cluster(TC, Success),
  snabbkaffe:stop(),
  logger:notice(asciiart:visible($%, "Complete ~p (success=~p)", [TC, Success])).

all() ->
  all(?MODULE).

all(Module) ->
  [I || {I, 1} <- Module:module_info(exports), I > 't_', I < 't`'].

wait_site_joined(WaitOnSites, Cluster, Site) ->
  lists:foreach(
    fun(Local) ->
        ?block_until(
           #{ ?snk_kind := classy_member_join
            , cluster   := Cluster
            , local     := Local
            , remote    := Site
            })
    end,
    WaitOnSites),
  %% Account for possible race condition since the hook emitting the event is the first:
  ct:sleep(100).

verify_cluster_connected(Sites) ->
  ?retry(1000, 10,
         ?assertEqual(
            #{I => #{ s_all => Sites
                    , s_conn => Sites
                    }
              || I <- Sites},
            #{I => #{ s_all => ?ON(I, classy:sites(all))
                    , s_conn => ?ON(I, classy:sites(connected))
                    }
              || I <- Sites})).

sync_kick(ExecOn, Target, Intent, WaitOn) ->
  Pred = fun(#{?snk_kind := classy_member_leave, remote := T, local := Local}) when T =:= Target ->
             lists:member(Local, WaitOn);
            (#{?snk_kind := classy_kicked_from_cluster, local := T}) when T =:= Target ->
             true;
            (_) ->
             false
         end,
  {ok, Sub} = snabbkaffe:subscribe(Pred, length(WaitOn), infinity, 0),
  ?ON(ExecOn, classy:kick_site(Target, Intent)),
  {ok, _} = snabbkaffe:receive_events(Sub),
  ok.

wait_site_kicked(WaitOnSites, Cluster, Site) ->
  lists:foreach(
    fun(Local) ->
        ?block_until(
           #{ ?snk_kind := classy_member_leave
            , cluster := Cluster
            , local := Local
            , remote := Site
            })
    end,
    WaitOnSites -- [Site]),
  case lists:member(Site, WaitOnSites) of
    true ->
      ?block_until(#{?snk_kind := classy_kicked_from_cluster, local := Site});
    false ->
      ok
  end,
  %% Account for possible race condition since the hook emitting the event is the first:
  ct:sleep(10).

initialization_hooks(RuntimeData, Trace) ->
  #{ nodes := Nodes
   , sites := Sites
   , clusters := Clusters
   } = RuntimeData,
  ?assertSameSet(
     Nodes,
     ?projection(node, ?of_kind(classy_on_node_init, Trace))),
  ?assertSameSet(
     Sites,
     ?projection(local, ?of_kind(classy_create_new_site, Trace))),
  ?assertSameSet(
     Clusters,
     ?projection(cluster, ?of_kind(classy_create_new_cluster, Trace))).

make_vote(HowToPreVote, HowToVote, Ref, NCommitSteps) ->
  #{ prepare  => {?MODULE, vote_prepare, [HowToPreVote, HowToVote, Ref]}
   , commit   => [{?MODULE, vote_commit, [Step, Ref]} ||
                   Step <- lists:seq(1, NCommitSteps)]
   , rollback => [{?MODULE, vote_rollback, [Ref]}]
   }.

make_post_vote(Ref) ->
  {?MODULE, post_vote, [Ref]}.

make_vote_on_fail(Ref) ->
  {?MODULE, vote_on_fail, [Ref]}.

vote_prepare(ForReal, Id, HowToPreVote, HowToVote, Ref) ->
  Result = case ForReal of
             true -> HowToVote;
             false -> HowToPreVote
           end,
  ?tp(classy_test_vote_prep,
      #{ ref => Ref
       , vote => Result
       , for_real => ForReal
       , id => Id
       }),
  Result.

vote_commit(Id, Step, Ref) ->
  ?tp(classy_test_vote_commit,
      #{ ref => Ref
       , step => Step
       , id => Id
       }).

vote_rollback(Id, Ref) ->
  ?tp(classy_test_vote_rollback, #{ref => Ref, id => Id}).

post_vote(Result, Id, Ref) ->
  ?tp(classy_test_post_vote, #{ref => Ref, result => Result, id => Id}).

vote_on_fail(FailInfo, Ref) ->
  ?tp(classy_test_vote_on_fail, FailInfo#{test_ref => Ref}).

async_join(Site, ToNode, Intent) ->
  Node = familiar:which_node({get_cluster(), Site}),
  {Req, {ok, _}} =
    ?wait_async_action(
       erpc:send_request(Node, classy, join_node, [ToNode, Intent]),
       #{?snk_kind := classy_joined_cluster, local := Site},
       5_000),
  Req.

delay_post_join(Gate, Intent) ->
  ?force_ordering(
     #{?snk_kind := Gate},
     #{?snk_kind := classy_post_join, intent := Intent}).

verify_no_votes(Nodes) ->
  %% TODO: using retry due to sporadic votes spawned by
  %% `classy_liveness'. Find a way to filter them out.
  ?retry(100, 10,
         begin
           Results = erpc:multicall(Nodes, ets, tab2list, [classy_vote_table]),
           %% Filter out node down votes that may occur sporadically:
           [?assertMatch({ok, [#classy_kv{k = ?tab_vsn}]}, Result, Node) || {Node, Result} <- lists:zip(Nodes, Results)]
         end).

-spec proper_printout(string(), list()) -> _.
proper_printout(Char, []) when Char =:= ".";
                               Char =:= "x";
                               Char =:= "!" ->
  ct:print("~s", [[Char]]);
proper_printout(Fmt, Args) ->
  ct:pal(Fmt, Args).

fuzz_node_name(Site) ->
  familiar:last_node({classy_test_fuzzer:familiar_cluster(), Site}).

%% Hooks used by `t_130_hello_custom_data':

hello_custom() ->
  #{custom_key => 42}.

hello_custom_low() ->
  #{custom_key => low}.

hello_override() ->
  #{site => ?OVERRIDE}.

hello_override_cluster() ->
  #{cluster => ?OVERRIDE}.

hello_override_mem_data() ->
  #{mem_data => ?OVERRIDE}.

hello_invalid() ->
  #{?INVALID_KEY => 42}.

pre_join_with_hello(Cluster, Remote, Node, Intent, Hello) ->
  persistent_term:put(
    {?MODULE, pre_join_with_hello},
    #{ args => {Cluster, Remote, Node, Intent}
     , hello => Hello
     }),
  ok.

%% A hook with the signature that `classy:pre_join/2' had before the hello
%% message was added to its arguments:
pre_join_old_signature(_Cluster, _Remote, _Node, _Intent) ->
  ok.

join(Site, Target) ->
  join(Site, Target, 5_000, join, ?classy_rl_ready).

join(Site, Target, Timeout, Intent, RunLevel) ->
  TargetNode = familiar:which_node({get_cluster(), Target}),
  Peers = ?ON(Target, classy:sites(connected)),
  {ok, TargetCluster} = ?ON(Target, classy:the_cluster()),
  Subs = [begin
            Pred = ?match_event(#{ ?snk_kind := classy_member_join
                                 , cluster   := TargetCluster
                                 , local     := I
                                 , remote    := Site
                                 }),
            {ok, Sub} = snabbkaffe:subscribe(Pred, Timeout),
            Sub
          end || I <- Peers],
  {ok, RLSub} = snabbkaffe:subscribe(
                  ?match_event(#{ ?snk_kind := classy_enter_run_level
                                , n := RunLevel
                                , local := Site
                                }),
                  Timeout),
  ?assertMatch(ok, ?ON(Site, classy:join_node(TargetNode, Intent))),
  [?assertMatch(
      {ok, [_]},
      snabbkaffe:receive_events(I))
   || I <- [RLSub | Subs]],
  %% TODO: create a nicer method to account for changes that happen
  %% after member_join event is emitted. Perhaps postpone it until the
  %% node is fully processed?
  ct:sleep(100),
  ok.
