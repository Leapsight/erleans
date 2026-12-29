%%% ---------------------------------------------------------------------------
%%% @author Tristan Sloughter <tristan.sloughter@spacetimeinsight.com>
%%% @copyright 2016 Space-Time Insight <tristan.sloughter@spacetimeinsight.com>
%%%
%%% @doc
%%% @end
%%% ---------------------------------------------------------------------------
-module(dist_lifecycle_SUITE).

-compile(export_all).

-include_lib("eunit/include/eunit.hrl").
-include_lib("common_test/include/ct.hrl").

-include("test_utils.hrl").

-define(NODE_CT, 'ct@127.0.0.1').
-define(NODE_A, 'a@127.0.0.1').

all() ->
    [
        %% Must be first: it needs the nodes not to have joined yet
        deduplication,
        manual_start_stop,
        activate_callback
    ].

init_per_suite(Config) ->
    application:load(partisan),
    application:load(erleans),
    application:set_env(partisan, peer_port, 10200),
    application:set_env(partisan, pid_encoding, false),
    application:set_env(
        partisan, partisan_peer_service_manager, partisan_pluggable_peer_service_manager
    ),
    %% lower gossip interval of partisan membership so it triggers more often
    %% in tests
    application:set_env(partisan, periodic_enabled, true),
    application:set_env(partisan, periodic_interval, 100),
    logger:set_application_level(partisan, error),
    logger:set_application_level(erleans, debug),
    {ok, _} = application:ensure_all_started(partisan),
    {ok, _} = application:ensure_all_started(bondy_mst),
    {ok, _} = application:ensure_all_started(erleans),
    Peers = start_nodes(),
    [{peers, Peers} | Config].

end_per_suite(Config) ->
    application:stop(erleans),
    application:stop(partisan),
    application:stop(bondy_mst),
    application:unload(erleans),
    application:unload(bondy_mst),

    _ = [ok = peer:stop(Peer) || Peer <- ?config(peers, Config)],

    ok.

%% =============================================================================
%% TEST CASES
%% =============================================================================

manual_start_stop(_Config) ->
    ok = join_nodes(),
    Grain1 = erleans:get_grain(test_grain, <<"grain1">>),
    Grain2 = erleans:get_grain(test_grain, <<"grain2">>),

    ?assertEqual(
        {ok, 1},
        test_grain:activated_counter(Grain1)
    ),

    ?assertEqual(
        {ok, 1},
        rpc:call(?NODE_A, test_grain, activated_counter, [Grain2])
    ),

    %% The registrations must reach the other node without an explicit sync
    ?until_match([_], erleans_pm:lookup(Grain2), 5),
    ?until_match([_], rpc:call(?NODE_A, erleans_pm, lookup, [Grain1]), 5),

    ProcRef1 = erleans_pm:whereis_name(Grain1),
    ProcRef2 = erleans_pm:whereis_name(Grain2),

    ct:pal("Grain1: ~p, At: ~p", [Grain1, ProcRef1]),
    ct:pal("Grain2: ~p, At: ~p", [Grain2, ProcRef2]),

    %% verify grain1 is on node ct and grain2 is on node a
    ?assertEqual(?NODE_CT, partisan_remote_ref:node(ProcRef1)),
    ?assertEqual(?NODE_A, partisan_remote_ref:node(ProcRef2)),

    ?assertEqual({ok, ?NODE_CT}, rpc:call(?NODE_A, test_grain, node, [Grain1])),
    ?assertEqual({ok, 1}, rpc:call(?NODE_A, test_grain, activated_counter, [Grain2])),

    timer:sleep(200),

    ?assertEqual({ok, ?NODE_A}, rpc:call(?NODE_A, test_grain, node, [Grain2])),
    ?assertEqual({ok, ?NODE_A}, test_grain:node(Grain2)),

    ok.

activate_callback(_Config) ->
    ok = join_nodes(),
    meck:new(test_grain, [passthrough]),
    meck:expect(
        test_grain,
        placement,
        fun() -> {callback, ?MODULE, activate_callback_placement} end
    ),
    Grain3 = erleans:get_grain(test_grain, <<"grain3">>),
    Expected = activate_callback_placement(Grain3),
    ?assertEqual({ok, Expected}, test_grain:node(Grain3)),
    meck:unload(test_grain).

deduplication(_Config) ->
    GrainRef = erleans:get_grain(test_grain, <<"duplicated">>),

    %% Each node activates its own copy, as they are not connected
    ?assertEqual({ok, ?NODE_CT}, test_grain:node(GrainRef)),
    ?assertEqual({ok, ?NODE_A}, rpc:call(?NODE_A, test_grain, node, [GrainRef])),

    [LocalProcRef] = erleans_pm:lookup(GrainRef),
    [RemoteProcRef] = rpc:call(?NODE_A, erleans_pm, lookup, [GrainRef]),
    ?assertNotEqual(LocalProcRef, RemoteProcRef),

    %% The local copy is misplaced. The remote node keeps the default, `true'.
    meck:new(erleans_grain, [passthrough]),
    meck:expect(erleans_grain, is_location_right, fun(_, _) -> false end),

    ok = join_nodes(),

    try
        ?until_match([RemoteProcRef], erleans_pm:lookup(GrainRef), 10),
        ?until_match([RemoteProcRef], rpc:call(?NODE_A, erleans_pm, lookup, [GrainRef]), 10)
    after
        meck:unload(erleans_grain)
    end.

%% =============================================================================
%% PRIVATE
%% =============================================================================

start_nodes() ->
    %, b, c, d],
    Nodes = [{?NODE_A, 10201}],
    ct:log("Starting nodes ~p", [Nodes]),
    start_nodes(Nodes, []).

start_nodes([], Acc) ->
    Acc;
start_nodes([{Node, PeerPort} | T], Acc) ->
    %% `peer' passes each element as a single argument, without splitting it
    Paths = lists:append([["-pa", filename:absname(Path)] || Path <- code:get_path()]),
    StartupFuns = [
        {logger, set_primary_config, [level, error]},
        {application, load, [partisan]},
        {application, load, [bondy_mst]},
        {application, load, [erleans]},
        {application, set_env, [erleans, providers, erleans_env(providers)]},
        {application, set_env, [erleans, default_provider, erleans_env(default_provider)]},
        {application, set_env, [erleans, pm_partitions, erleans_env(pm_partitions)]},
        {application, set_env, [partisan, pid_encoding, false]},
        {application, set_env, [partisan, periodic_enabled, true]},
        {application, set_env, [partisan, periodic_interval, 100]},
        {application, set_env, [partisan, peer_port, PeerPort]},
        {application, set_env, [
            partisan, partisan_peer_service_manager, partisan_pluggable_peer_service_manager
        ]},
        {application, ensure_all_started, [partisan]},
        {application, ensure_all_started, [bondy_mst]},
        {application, ensure_all_started, [erleans]}
    ],

    ct:log("Starting node ~p from node ~p paths ~p", [Node, node(), Paths]),

    [Name, Host] = string:split(atom_to_list(Node), "@"),

    %% Not linked: init_per_suite runs in a process that exits before the
    %% test cases run. The peer still stops if the CT node goes down.
    {ok, Pid, HostNode} = peer:start(#{
        name => Name,
        host => Host,
        longnames => true,
        %% Keeps the control link independent of the distribution
        connection => standard_io,
        args => Paths
    }),

    ct:pal("Node ~p [OK]", [HostNode]),

    _ = [startup_call(Pid, MFA) || MFA <- StartupFuns],

    timer:sleep(1000),
    true = net_kernel:connect_node(Node),
    start_nodes(T, [Pid | Acc]).

%% The peer uses the same erleans configuration as this node
erleans_env(Key) ->
    {ok, Value} = application:get_env(erleans, Key),
    Value.

startup_call(Pid, {application, ensure_all_started, [App]}) ->
    {ok, _} = peer:call(Pid, application, ensure_all_started, [App], 30000);
startup_call(Pid, {M, F, A}) ->
    peer:call(Pid, M, F, A).

join_nodes() ->
    rpc:call(?NODE_A, partisan_peer_service, join, [
        #{
            name => ?NODE_CT,
            listen_addrs => [#{ip => {127, 0, 0, 1}, port => 10200}],
            parallelism => 1
        }
    ]),

    ok = partisan_peer_service:join(#{
        name => ?NODE_A,
        listen_addrs => [#{ip => {127, 0, 0, 1}, port => 10201}],
        parallelism => 1
    }),

    ok.

%% used by activate_callback
activate_callback_placement(_GrainRef) ->
    ?NODE_A.
