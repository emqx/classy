%%--------------------------------------------------------------------
%% Copyright (c) 2019-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%
%% Licensed under the Apache License, Version 2.0 (the "License");
%% you may not use this file except in compliance with the License.
%% You may obtain a copy of the License at
%%
%%     http://www.apache.org/licenses/LICENSE-2.0
%%
%% Unless required by applicable law or agreed to in writing, software
%% distributed under the License is distributed on an "AS IS" BASIS,
%% WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
%% See the License for the specific language governing permissions and
%% limitations under the License.
%%--------------------------------------------------------------------

-module(classy_discovery_etcd_SUITE).

-compile(export_all).
-compile(nowarn_export_all).

-include_lib("eunit/include/eunit.hrl").

-define(ETCD_PORT, 2379).
-define(SERVER, "http://127.0.0.1:" ++ integer_to_list(?ETCD_PORT)).
-define(HOST, "127.0.0.1:" ++ integer_to_list(?ETCD_PORT)).

-define(LEASE, 42).

-define(CONN, classy_discovery_etcd).

all() ->
  classy_SUITE:all(?MODULE).

%% Testcases that need an etcd service running on localhost:
init_per_testcase(TestCase, Config)
  when TestCase =:= t_v3_etcd;
       TestCase =:= t_restart_process ->
  case {etcd_available(), whereis(classy_autocluster_sup)} of
    {false, _} ->
      {skip, no_etcd};
    {true, Pid} when is_pid(Pid) ->
      {skip, autocluster_supervisor_is_already_running};
    {true, undefined} ->
      %% The real `eetcd' library keeps its connections in a table owned
      %% by the `eetcd' application:
      EetcdWasRunning = lists:keymember(eetcd, 1, application:which_applications()),
      {ok, _} = application:ensure_all_started(eetcd),
      [{eetcd_was_running, EetcdWasRunning} | Config]
  end;
init_per_testcase(_TestCase, Config) ->
  Config.

end_per_testcase(TestCase, Config)
  when TestCase =:= t_v3_etcd;
       TestCase =:= t_restart_process ->
  case proplists:get_value(eetcd_was_running, Config) of
    false -> application:stop(eetcd);
    _ -> ok
  end;
end_per_testcase(TestCase, _Config)
  when TestCase =:= t_v2_discover;
       TestCase =:= t_v2_lock;
       TestCase =:= t_v2_unlock;
       TestCase =:= t_v2_register;
       TestCase =:= t_v2_unregister;
       TestCase =:= t_v2_default_cluster_name;
       TestCase =:= t_v2_binary_options;
       TestCase =:= t_v3;
       TestCase =:= t_v3_binary_options ->
  _ = meck:unload();
end_per_testcase(_TestCase, _Config) ->
  ok.

%%================================================================================
%% Options
%%================================================================================

t_needs_server(_) ->
  ?assert(classy_discovery_etcd:needs_server(options())),
  ?assert(classy_discovery_etcd:needs_server(#{version => v3})),
  ?assertNot(classy_discovery_etcd:needs_server(#{version => v2})),
  ?assertNot(classy_discovery_etcd:needs_server(v2_options())).

t_missing_options(_) ->
  %% `server' and `prefix' are required by both versions of the API:
  NoServer = maps:remove(server, options()),
  NoPrefix = maps:remove(prefix, options()),
  ?assertError({badkey, server}, classy_discovery_etcd:init(NoServer)),
  ?assertError({badkey, prefix}, classy_discovery_etcd:init(NoPrefix)),
  %% The discovery strategy callbacks never throw: the error is logged
  %% and reported to the caller:
  ?assertEqual({error, callback_crashed},
               classy_discovery_strategy:lock(classy_discovery_etcd, NoServer#{version => v2})),
  ?assertEqual({error, callback_crashed},
               classy_discovery_strategy:lock(classy_discovery_etcd, NoPrefix#{version => v2})).

%%================================================================================
%% Regression test: the supervisor reads the options of the etcd strategy
%%================================================================================

t_supervisor_children(_) ->
  with_hooks(
    fun() ->
      ?assertEqual([autocluster], with_env({etcd, v2_options()}, fun children/0)),
      ?assertEqual([autocluster, classy_discovery_etcd],
                   with_env({etcd, options()}, fun children/0)),
      ?assertEqual([autocluster], with_env({manual, #{}}, fun children/0))
    end).

%%================================================================================
%% Version 2 of the API (mocked over HTTP)
%%================================================================================

t_v2_discover(_) ->
  mock_httpc(),
  Json = <<"{\"node\": {\"nodes\": [{\"key\": \"emqxcl/n1@127.0.0.1\"}]}}">>,
  expect_get("v2/keys/emqxcl/emqxcl/nodes", [{recursive, true}], {ok, json:decode(Json)}),
  {ok, ['n1@127.0.0.1']} = classy_discovery_strategy:discover(classy_discovery_etcd, v2_options()).

t_v2_lock(_) ->
  mock_httpc(),
  expect_put("v2/keys/emqxcl/emqxcl/lock", lock_params()),
  ok = classy_discovery_strategy:lock(classy_discovery_etcd, v2_options()).

t_v2_unlock(_) ->
  mock_httpc(),
  expect_delete("v2/keys/emqxcl/emqxcl/lock", [{'prevExist', true}, {'prevValue', node()}]),
  ok = classy_discovery_strategy:unlock(classy_discovery_etcd, v2_options()).

t_v2_register(_) ->
  mock_httpc(),
  ok = meck:new(classy_autocluster_sup, [non_strict, passthrough, no_history]),
  MFA = {classy_discovery_etcd, etcd_set_node_key, [v2_options()]},
  ok = meck:expect(classy_autocluster_sup, start_child,
                   fun(ekka_node_ttl, [60, Ret]) ->
                       ?assertEqual(MFA, Ret),
                       {ok, self()}
                   end),
  expect_put(node_path(), [{ttl, 60}]),
  ok = classy_discovery_strategy:register(classy_discovery_etcd, v2_options()).

t_v2_unregister(_) ->
  mock_httpc(),
  ok = meck:new(classy_autocluster_sup, [non_strict, passthrough, no_history]),
  ok = meck:expect(classy_autocluster_sup, stop_child,
                   fun(ekka_node_ttl) -> ok end),
  expect_delete(node_path(), []),
  ok = classy_discovery_strategy:unregister(classy_discovery_etcd, v2_options()).

t_v2_default_cluster_name(_) ->
  mock_httpc(),
  Options = maps:remove(cluster_name, v2_options()),
  expect_put("v2/keys/emqxcl/ekkacl/lock", lock_params()),
  ok = classy_discovery_strategy:lock(classy_discovery_etcd, Options).

%% The configuration values may arrive as binaries:
t_v2_binary_options(_) ->
  mock_httpc(),
  Options = (v2_options())#{ server => [list_to_binary(?SERVER)]
                           , prefix => <<"emqxcl">>
                           , cluster_name => <<"emqxcl">>
                           },
  expect_put("v2/keys/emqxcl/emqxcl/lock", lock_params()),
  ok = classy_discovery_strategy:lock(classy_discovery_etcd, Options).

%%================================================================================
%% Version 3 of the API (mocked eetcd)
%%================================================================================

t_v3(_) ->
  mock_eetcd(),
  {ok, Pid} = classy_discovery_etcd:start_link(options()),
  try
    expect_kv_put(node_key(), node_binary(), ?LEASE),
    expect_kv_delete(node_key()),
    expect_kv_get("emqxcl/ekkacl/nodes/"),
    expect_lock(),
    ok = meck:expect(eetcd_lock, unlock,
                     fun(?CONN, <<"lock">>) ->
                         {ok, #{}}
                     end),
    ?assertEqual({ok, [node()]}, classy_discovery_strategy:discover(classy_discovery_etcd, options())),
    ok = classy_discovery_strategy:register(classy_discovery_etcd, options()),
    ok = classy_discovery_strategy:lock(classy_discovery_etcd, options()),
    ok = classy_discovery_strategy:unlock(classy_discovery_etcd, options()),
    ok = classy_discovery_strategy:unregister(classy_discovery_etcd, options())
  after
    gen_server:stop(Pid)
  end,
  %% The connection is closed when the process terminates:
  ?assert(meck:called(eetcd, close, [?CONN])).

%% The configuration values may arrive as binaries:
t_v3_binary_options(_) ->
  mock_eetcd(),
  Options = (options())#{server => [list_to_binary(?SERVER)], prefix => <<"emqxcl">>},
  {ok, Pid} = classy_discovery_etcd:start_link(Options),
  try
    expect_kv_put(node_key(), node_binary(), ?LEASE),
    ok = classy_discovery_strategy:register(classy_discovery_etcd, Options)
  after
    gen_server:stop(Pid)
  end.

%%================================================================================
%% Testcases that run against a real etcd service
%%================================================================================

t_v3_etcd(_) ->
  %% Use a unique prefix, so the keys left by the earlier runs do not
  %% interfere with the test:
  Prefix = unique_prefix(),
  Options = (options())#{prefix => Prefix},
  %% A second cluster's keys sort after ours, outside the discovery prefix.
  OtherNode = 'other@127.0.0.1',
  OtherKey = node_key(Prefix ++ "2", OtherNode),
  {ok, Pid} = classy_discovery_etcd:start_link(Options),
  try
    {ok, _} = eetcd_kv:put(?CONN, OtherKey, atom_to_binary(OtherNode, utf8)),
    ok = classy_discovery_strategy:register(classy_discovery_etcd, Options),
    ?assertEqual({ok, [node()]}, classy_discovery_strategy:discover(classy_discovery_etcd, Options)),
    ok = classy_discovery_strategy:lock(classy_discovery_etcd, Options),
    ok = classy_discovery_strategy:unlock(classy_discovery_etcd, Options),
    ok = classy_discovery_strategy:unregister(classy_discovery_etcd, Options),
    ?assertEqual({ok, []}, classy_discovery_strategy:discover(classy_discovery_etcd, Options))
  after
    _ = eetcd_kv:delete(?CONN, OtherKey),
    gen_server:stop(Pid)
  end.

t_restart_process(_) ->
  %% Killing the etcd connection process must not take down its
  %% supervisor, and the process must be restarted:
  Options = (options())#{prefix => unique_prefix()},
  with_hooks(
    fun() ->
      with_env({etcd, Options},
               fun() ->
                 {ok, Sup} = classy_autocluster_sup:start_link(),
                 try
                   Pid = whereis(classy_discovery_etcd),
                   ?assert(is_pid(Pid)),
                   Ref = monitor(process, Pid),
                   exit(Pid, kill),
                   receive {'DOWN', Ref, process, Pid, _} -> ok
                   after 1_000 -> error(proc_not_killed)
                   end,
                   ?assert(is_process_alive(Sup)),
                   wait_until(fun() ->
                                New = whereis(classy_discovery_etcd),
                                is_pid(New) andalso New =/= Pid
                              end),
                   ?assert(is_process_alive(Sup))
                 after
                   stop_supervisor(Sup)
                 end
               end)
    end).

%%================================================================================
%% Internal functions
%%================================================================================

%% The options, as they are written in the configuration:
options() ->
  #{server => [?SERVER], prefix => "emqxcl"}.

v2_options() ->
  (options())#{version => v2, node_ttl => 60, cluster_name => "emqxcl"}.

lock_params() ->
  [{ttl, 30}, {'prevExist', false}, {value, node()}].

node_binary() ->
  atom_to_binary(node(), utf8).

%% Key of the local node, as it is passed to `eetcd', for the prefix "emqxcl":
node_key() ->
  node_key("emqxcl").

node_key(Prefix) ->
  node_key(Prefix, node()).

node_key(Prefix, Node) ->
  Prefix ++ "/ekkacl/nodes/" ++ atom_to_list(Node).

node_path() ->
  "v2/keys/emqxcl/emqxcl/nodes/" ++ atom_to_list(node()).

unique_prefix() ->
  "classy-ct-" ++ integer_to_list(erlang:unique_integer([positive])).

%%================================================================================
%% Mocks
%%================================================================================

mock_httpc() ->
  ok = meck:new(classy_httpc, [non_strict, no_history]).

expect_get(Path, Params, Ret) ->
  ok = meck:expect(classy_httpc, get,
                   fun(Server, GotPath, GotParams, Opts) ->
                       ?assertEqual(?SERVER, Server),
                       ?assertEqual(Path, GotPath),
                       ?assertEqual(Params, GotParams),
                       ?assertEqual([], Opts),
                       Ret
                   end).

expect_put(Path, Params) ->
  ok = meck:expect(classy_httpc, put,
                   fun(Server, GotPath, GotParams, Opts) ->
                       ?assertEqual(?SERVER, Server),
                       ?assertEqual(Path, GotPath),
                       ?assertEqual(Params, GotParams),
                       ?assertEqual([], Opts),
                       {ok, json:decode(<<"{\"errorCode\": 0}">>)}
                   end).

expect_delete(Path, Params) ->
  ok = meck:expect(classy_httpc, delete,
                   fun(Server, GotPath, GotParams, Opts) ->
                       ?assertEqual(?SERVER, Server),
                       ?assertEqual(Path, GotPath),
                       ?assertEqual(Params, GotParams),
                       ?assertEqual([], Opts),
                       {ok, json:decode(<<"{\"errorCode\": 0}">>)}
                   end).

%% Replace the functions of `eetcd' that talk to the etcd service.  The
%% rest of the library is used as is.
mock_eetcd() ->
  ok = meck:new([eetcd, eetcd_lease, eetcd_kv, eetcd_lock], [non_strict, passthrough]),
  %% The connection is closed before it is opened, and when the process
  %% terminates:
  ok = meck:expect(eetcd, close, fun(?CONN) -> ok end),
  ok = meck:expect(eetcd, open,
                   fun(Conn, Hosts, TransportOpts) ->
                       ?assertEqual(?CONN, Conn),
                       ?assertEqual([?HOST], Hosts),
                       ?assertEqual([{transport, tcp}], TransportOpts),
                       {ok, self()}
                   end),
  ok = meck:expect(eetcd_lease, grant,
                   fun(Conn, TTL) ->
                       ?assertEqual(?CONN, Conn),
                       ?assertEqual(5, TTL),
                       {ok, #{'ID' => ?LEASE}}
                   end),
  ok = meck:expect(eetcd_lease, keep_alive,
                   fun(Conn, Lease) ->
                       ?assertEqual(?CONN, Conn),
                       ?assertEqual(?LEASE, Lease),
                       {ok, self()}
                   end),
  ok = meck:expect(eetcd_lease, revoke,
                   fun(Conn, Lease) ->
                       ?assertEqual(?CONN, Conn),
                       ?assertEqual(?LEASE, Lease),
                       ok
                   end).

expect_kv_put(Key, Value, Lease) ->
  ok = meck:expect(eetcd_kv, put,
                   fun(Ctx) ->
                       ?assertEqual(?CONN, maps:get(eetcd_conn_name, Ctx)),
                       ?assertEqual(Key, maps:get(key, Ctx)),
                       ?assertEqual(Value, maps:get(value, Ctx)),
                       ?assertEqual(Lease, maps:get(lease, Ctx)),
                       {ok, #{}}
                   end).

expect_kv_delete(Key) ->
  ok = meck:expect(eetcd_kv, delete,
                   fun(Ctx) ->
                       ?assertEqual(Key, maps:get(key, Ctx)),
                       {ok, #{}}
                   end).

expect_kv_get(NodesKey) ->
  ok = meck:expect(eetcd_kv, get,
                   fun(Ctx) ->
                       ?assertEqual(NodesKey, maps:get(key, Ctx)),
                       ?assertEqual(eetcd:get_prefix_range_end(NodesKey), maps:get(range_end, Ctx)),
                       {ok, #{kvs => [#{key => node_key(), value => node_binary()}]}}
                   end).

expect_lock() ->
  ok = meck:expect(eetcd_lock, lock,
                   fun(Ctx) ->
                       ?assertEqual(<<"emqxcl/ekkacl/lock/">>, maps:get(name, Ctx)),
                       ?assertEqual(?LEASE, maps:get(lease, Ctx)),
                       {ok, #{key => <<"lock">>}}
                   end).

%%================================================================================
%% Helpers
%%================================================================================

%% `classy_discovery_strategy:get/0' reads the strategies from the hook
%% table, that is created by the classy application.  Create it when the
%% application is not running:
with_hooks(Fun) ->
  case ets:info(classy_hook) of
    undefined ->
      classy_hook:init(),
      try
        Fun()
      after
        ets:delete(classy_hook)
      end;
    _ ->
      Fun()
  end.

with_env(Strategy, Fun) ->
  Old = application:get_env(classy, discovery_strategy),
  application:set_env(classy, discovery_strategy, Strategy),
  try
    Fun()
  after
    case Old of
      {ok, OldStrategy} -> application:set_env(classy, discovery_strategy, OldStrategy);
      undefined -> application:unset_env(classy, discovery_strategy)
    end
  end.

children() ->
  {ok, {_Flags, ChildSpecs}} = classy_autocluster_sup:init([]),
  [ID || #{id := ID} <- ChildSpecs].

stop_supervisor(Sup) ->
  unlink(Sup),
  Ref = monitor(process, Sup),
  exit(Sup, shutdown),
  receive {'DOWN', Ref, process, Sup, _} -> ok
  after 5_000 -> error(supervisor_not_stopped)
  end.

wait_until(Fun) ->
  wait_until(Fun, 100).

wait_until(_Fun, 0) ->
  error(timeout);
wait_until(Fun, Retries) ->
  case Fun() of
    true ->
      ok;
    false ->
      timer:sleep(100),
      wait_until(Fun, Retries - 1)
  end.

etcd_available() ->
  case gen_tcp:connect("127.0.0.1", ?ETCD_PORT, [], 1_000) of
    {ok, Socket} ->
      ok = gen_tcp:close(Socket),
      true;
    {error, _} ->
      false
  end.
