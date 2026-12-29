%%%--------------------------------------------------------------------
%%% Copyright Tristan Sloughter 2019. All Rights Reserved.
%%%
%%% Licensed under the Apache License, Version 2.0 (the "License");
%%% you may not use this file except in compliance with the License.
%%% You may obtain a copy of the License at
%%%
%%%     http://www.apache.org/licenses/LICENSE-2.0
%%%
%%% Unless required by applicable law or agreed to in writing, software
%%% distributed under the License is distributed on an "AS IS" BASIS,
%%% WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
%%% See the License for the specific language governing permissions and
%%% limitations under the License.
%%%
%% @doc
%% @end
%%%-------------------------------------------------------------------

-module(erleans_app).

-behaviour(application).

-export([start/2,
         stop/1]).

-include_lib("kernel/include/logger.hrl").

start(_StartType, _StartArgs) ->
    ok = setup_partisan(),
    _ = application:ensure_all_started(partisan, permanent),
    %% Partisan drops broadcasts for handlers without a group. Setting
    %% `broadcast_mods' is not enough, as Partisan may already be running.
    %% This is idempotent.
    {ok, _} = partisan_broadcast:start_group(erleans_registry_partition),
    _ = application:ensure_all_started(bondy_mst, permanent),

    Config = application:get_all_env(erleans),
    erleans_sup:start_link(Config).

stop(_State) ->
    erleans_cluster:leave(),
    ok.




%% =============================================================================
%% PRIVATE
%% =============================================================================



setup_partisan() ->
    Env0 = maps:from_list(application:get_all_env(partisan)),
    BroadcastMods = maps:get(broadcast_mods, Env0, []),
    Overrides = #{
        broadcast_mods => ordsets:to_list(
            ordsets:union(
                ordsets:from_list([partisan_plumtree_backend]),
                ordsets:from_list(BroadcastMods)
            )
        )
    },
    Env1 = maps:merge(Env0, Overrides),
    application:set_env([{partisan, maps:to_list(Env1)}]).

