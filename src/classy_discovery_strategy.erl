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

-module(classy_discovery_strategy).
-moduledoc """
This module defines a behavior of discovery strategy.
""".

-export([hook/2]).
-export([ get/0
        , is_singleton_strategy/0
        , hello_custom_data/0
        , pre_join/5
        , discover/2
        , lock/2
        , unlock/2
        , register/2
        , unregister/2
        ]).

-export_type([options/0, t/0]).

-include_lib("snabbkaffe/include/trace.hrl").

%%================================================================================
%% Callback and type declarations
%%================================================================================

-type t() :: {module(), options()}.

%% Strategy-specific parameters of the discovery_strategy configuration.
-type options() :: map().

-callback discover(options()) -> {ok, [node()]} | {error, term()}.

-callback lock(options()) -> ok | ignore | {error, term()}.

-callback unlock(options()) -> ok | ignore | {error, term()}.

-callback register(options()) -> ok | ignore | {error, term()}.

-callback unregister(options()) -> ok | ignore | {error, term()}.

-optional_callbacks([lock/1, unlock/1, register/1, unregister/1]).

-define(hook, ?MODULE).

%%================================================================================
%% API functions
%%================================================================================

-doc """
Register a discovery strategy.

Callbacks registered here match on the @ref{discovery_strategy} configuration
and return callback module implementing @code{classy_discovery_strategy} behavior.

The first hook that returns @code{@{ok, Module@}} wins
and handles all the callbacks for the next discovery cycle.
""".
-spec hook(fun(({atom(), options()}) -> {ok, module()} | undefined), classy_hook:prio()) -> classy_hook:hook().
hook(Fun, Prio) when is_function(Fun, 1), is_number(Prio) ->
  classy_hook:insert(?hook, Fun, Prio).

-doc """
Read @ref{discovery_strategy} environment variable and decide which strategy to use.
""".
-spec get() -> t() | undefined.
get() ->
  Conf = get_conf(),
  case classy_hook:first_match(?hook, [Conf]) of
    {ok, Module} ->
      {_Method, Options} = Conf,
      {Module, Options};
    undefined ->
      undefined
  end.

-doc """
Return @code{true} if @ref{discovery_strategy} is @code{singleton}.
""".
-spec is_singleton_strategy() -> boolean().
is_singleton_strategy() ->
  {Strategy, _Options} = get_conf(),
  Strategy =:= singleton.

-doc false.
-spec get_conf() -> {atom(), options()}.
get_conf() ->
  application:get_env(classy, discovery_strategy, {manual, #{}}).

-doc """
A hook that reports in the hello message of the local site whether it uses the
@code{singleton} strategy.

It is registered as a @erlfn{ref,erlref,classy,hello_custom_data,2} hook.
""".
-spec hello_custom_data() -> #{singleton_strategy => boolean()}.
hello_custom_data() ->
  #{singleton_strategy => is_singleton_strategy()}.

-doc """
A hook that refuses joining a cluster when either side uses the @code{singleton} strategy.

The strategy is a promise that the site never becomes a member of a multi-site cluster:
the data of such a site may be impossible to replicate. Therefore the promise holds for
manual joins and for the joins initiated by autocluster alike, and a remote site that
keeps it cannot be joined either.

The hook is registered as a @erlfn{ref,erlref,classy,pre_join,2} hook that takes the
hello message of the remote site, where the remote site reports whether it uses the
strategy. A remote site that runs a version of classy that does not report it is not
treated as a singleton.
""".
-spec pre_join(classy:cluster_id(), classy:site(), node(), classy:join_intent(), classy:hello()) ->
        ok | {error, _}.
pre_join(_Cluster, _Remote, Node, _Intent, Hello) ->
  case {is_singleton_strategy(), maps:get(singleton_strategy, Hello, false)} of
    {true, _} ->
      {error, {singleton_strategy, node()}};
    {_, true} ->
      {error, {singleton_strategy, Node}};
    _ ->
      ok
  end.

%%================================================================================
%% Internal exports
%%================================================================================

-doc false.
-spec discover(module(), options()) -> {ok, [node()]} | {error, term()}.
discover(Mod, Options) ->
  safe_call(Mod, ?FUNCTION_NAME, Options).

-doc false.
-spec lock(module(), options()) -> ok | ignore | {error, term()}.
lock(Mod, Options) ->
  case erlang:function_exported(Mod, ?FUNCTION_NAME, 1) of
    true ->
      safe_call(Mod, ?FUNCTION_NAME, Options);
    false ->
      ok
  end.

-doc false.
-spec unlock(module(), options()) -> ok | ignore | {error, term()}.
unlock(Mod, Options) ->
  case erlang:function_exported(Mod, ?FUNCTION_NAME, 1) of
    true ->
      safe_call(Mod, ?FUNCTION_NAME, Options);
    false ->
      ok
  end.

-doc false.
-spec register(module(), options()) -> ok | ignore | {error, term()}.
register(Mod, Options) ->
  case erlang:function_exported(Mod, ?FUNCTION_NAME, 1) of
    true ->
      safe_call(Mod, ?FUNCTION_NAME, Options);
    false ->
      ok
  end.

-doc false.
-spec unregister(module(), options()) -> ok | ignore | {error, term()}.
unregister(Mod, Options) ->
  case erlang:function_exported(Mod, ?FUNCTION_NAME, 1) of
    true ->
      safe_call(Mod, ?FUNCTION_NAME, Options);
    false ->
      ok
  end.

%%================================================================================
%% Internal functions
%%================================================================================

safe_call(Module, Function, Options) ->
  try apply(Module, Function, [Options])
  catch
    EC:Err:Stack ->
      ?tp(warning, classy_discovery_failure,
          #{ EC       => Err
           , stack    => Stack
           , module   => Module
           , function => Function
           , options  => Options
           }),
      {error, callback_crashed}
  end.
