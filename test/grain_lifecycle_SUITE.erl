%%% ---------------------------------------------------------------------------
%%% @author Tristan Sloughter <tristan.sloughter@spacetimeinsight.com>
%%% @copyright 2016 Space-Time Insight <tristan.sloughter@spacetimeinsight.com>
%%%
%%% @doc
%%% @end
%%% ---------------------------------------------------------------------------
-module(grain_lifecycle_SUITE).

-compile(export_all).

-include_lib("eunit/include/eunit.hrl").
-include_lib("common_test/include/ct.hrl").

-include("test_utils.hrl").

all() ->
    [
        {group, deactivate_after_2},
        {group, deactivate_after_30},
        {group, deactivate_after_60},
        {group, deactivate_after_50000}
    ].

groups() ->
    [
        {deactivate_after_2, [], [
            manual_start_stop,
            ephemeral_state,
            no_provider_grain,
            exit_notfound,
            deactivate_request
        ]},
        {deactivate_after_60, [], [bad_etag_save]},
        {deactivate_after_30, [], [request_types]},
        {deactivate_after_50000, [], [
            local_activations,
            request_during_save_sees_saved_state,
            failed_save_unregisters_grain,
            calls_racing_deactivation,
            call_retried_if_grain_is_gone,
            call_not_retried_if_grain_crashes,
            message_not_formatted_unless_recording,
            recorded_message_is_limited
        ]}
    ].

init_per_suite(Config) ->
    Config.

end_per_suite(_Config) ->
    ok.

init_per_group(deactivate_after_2, Config) ->
    init_per_group_(2, Config);
init_per_group(deactivate_after_30, Config) ->
    init_per_group_(30, Config);
init_per_group(deactivate_after_60, Config) ->
    init_per_group_(60, Config);
init_per_group(deactivate_after_50000, Config) ->
    init_per_group_(50000, Config).

init_per_group_(DeactivateAfter, Config) ->
    application:load(partisan),
    application:load(bondy_mst),
    application:load(erleans),
    logger:set_application_level(partisan, error),
    logger:set_application_level(bondy_mst, error),
    application:set_env(erleans, deactivate_after, DeactivateAfter),
    {ok, _} = application:ensure_all_started(partisan),
    {ok, _} = application:ensure_all_started(bondy_mst),
    {ok, _} = application:ensure_all_started(erleans),
    Config.

end_per_group(_, _Config) ->
    application:stop(erleans),
    application:stop(partisan),
    application:stop(bondy_mst),
    application:unload(erleans),
    application:unload(bondy_mst),
    ok.

init_per_testcase(message_not_formatted_unless_recording, Config) ->
    mock_span(false),
    Config;
init_per_testcase(recorded_message_is_limited, Config) ->
    mock_span(true),
    Config;
init_per_testcase(_, Config) ->
    Config.

end_per_testcase(TestCase, _Config) when
    TestCase == message_not_formatted_unless_recording;
    TestCase == recorded_message_is_limited
->
    meck:unload(ot_span);
end_per_testcase(_, _Config) ->
    ok.

mock_span(IsRecording) ->
    meck:new(ot_span, [passthrough]),
    meck:expect(ot_span, is_recording, fun(_, _) -> IsRecording end),
    meck:expect(ot_span, set_attribute, fun(_, _, _, _) -> true end).

%% Values set for the message attribute after a large cast is handled
recorded_messages() ->
    Grain = erleans:get_grain(test_grain, <<"traced">>),
    ok = erleans_grain:cast(Grain, {large, lists:seq(1, 100000)}),
    %% Handled after the cast
    {ok, _} = test_grain:node(Grain),
    [V || {_, {ot_span, set_attribute, [_, _, <<"grain_msg">>, V]}, _} <- meck:history(ot_span)].

message_not_formatted_unless_recording(_Config) ->
    ?assertEqual([], recorded_messages()).

recorded_message_is_limited(_Config) ->
    [Large | _] = Values = recorded_messages(),
    ?assertMatch(<<"{large,", _/binary>>, Large),
    [?assert(is_binary(V) andalso byte_size(V) < 1200) || V <- Values].

manual_start_stop(_Config) ->
    Grain1 = erleans:get_grain(test_grain, <<"manual-start-stop-grain1">>),
    Grain2 = erleans:get_grain(test_grain, <<"manual-start-stop-grain2">>),
    timer:sleep(5000),

    ?assertEqual({ok, 1}, test_grain:activated_counter(Grain1)),
    ?assertEqual({ok, 1}, test_grain:activated_counter(Grain2)),

    %% with a leasetime of 2 seconds it should be gone now, but we sleep
    %% just in case
    timer:sleep(2000),
    ?UNTIL(erleans_pm:whereis_name(Grain1) =:= undefined),
    ?UNTIL(erleans_pm:whereis_name(Grain2) =:= undefined),

    %% sending message by asking for the counter again will re-activate grain
    %% and increment the activated counter
    ?assertEqual({ok, 2}, test_grain:activated_counter(Grain1)),

    %% deactivation should be 1 for grain2
    ?assertEqual({ok, 1}, test_grain:deactivated_counter(Grain2)),

    ok.

bad_etag_save(_Config) ->
    application:set_env(erleans, deactivate_after, 60),
    Grain =
        #{provider := {ProviderModule, ProviderName}} = erleans:get_grain(
            test_grain, <<"bad-etag-save-grain">>
        ),

    ?assertEqual({ok, 1}, test_grain:activated_counter(Grain)),

    OldETag = erlang:phash2(#{activated_counter => 1, deactivated_counter => 0, call_counter => 0}),
    NewState = #{activated_counter => 2, deactivated_counter => 0, call_counter => 0},
    NewETag = erlang:phash2(NewState),
    ok = ProviderModule:update(
        test_grain, ProviderName, <<"bad-etag-save-grain">>, NewState, OldETag, NewETag
    ),

    %% Now a save call should crash the grain
    ?assertMatch({exit, saved_etag_changed}, test_grain:save(Grain)),

    ?UNTIL(erleans_pm:whereis_name(Grain) =:= undefined),

    %% resulting in a new activation when called again
    ?assertEqual({ok, 3}, test_grain:activated_counter(Grain)),

    ok.

ephemeral_state(_Config) ->
    application:set_env(erleans, deactivate_after, 1),
    Grain = erleans:get_grain(test_ephemeral_state_grain, <<"ephemeral-state-grain">>),

    ?assertEqual({ok, 1}, test_ephemeral_state_grain:activated_counter(Grain)),
    ?assertEqual({ok, 0}, test_ephemeral_state_grain:ephemeral_counter(Grain)),

    ?assertEqual(ok, test_ephemeral_state_grain:increment_ephemeral_counter(Grain)),

    %% with a leasetime of 1 second it should be gone now
    ?UNTIL(erleans_pm:whereis_name(Grain) =:= undefined),

    %% sending message by asking for the counter again will re-activate grain
    %% and increment the activated counter
    ?assertMatch({ok, N} when N > 1, test_ephemeral_state_grain:activated_counter(Grain)),
    %% But ephemeral counter should be 0 again
    ?assertEqual({ok, 0}, test_ephemeral_state_grain:ephemeral_counter(Grain)),

    ok.

no_provider_grain(_Config) ->
    application:set_env(erleans, deactivate_after, 60),
    Grain = erleans:get_grain(no_provider_test_grain, <<"no_provider">>),

    ?assertEqual(hello, no_provider_test_grain:hello(Grain)),

    %% attempt to save state through erleans_grain without a provider configured
    ?assertExit({no_provider_configured, _}, no_provider_test_grain:save(Grain)),

    ok.

request_types(_Config) ->
    application:set_env(erleans, deactivate_after, 30),
    Grain = erleans:get_grain(test_grain, <<"request-types-grain">>),

    ?assertEqual({ok, partisan:node()}, test_grain:node(Grain)),

    GrainPid = (fun
        Loop(0) ->
            error(waaah);
        Loop(N) ->
            case erleans_pm:whereis_name(Grain) of
                Term ->
                    case partisan_remote_ref:is_pid(Term) of
                        true ->
                            Term;
                        false ->
                            timer:sleep(1),
                            Loop(N - 1)
                    end
            end
    end)(
        200
    ),

    %% spawn a requestor which will keep the grain alive
    spawn(fun() ->
        [
            begin
                timer:sleep(12),
                {ok, _Ct} = test_grain:activated_counter(Grain)
                % ~48 ms
            end
         || _ <- lists:seq(1, 4)
        ]
    end),
    timer:sleep(40),

    %% make sure we still have the same grain
    GrainPid2 = (fun
        Loop(0) ->
            error(waaah);
        Loop(N) ->
            case erleans_pm:whereis_name(Grain) of
                Term ->
                    case partisan_remote_ref:is_pid(Term) of
                        true ->
                            Term;
                        false ->
                            timer:sleep(1),
                            Loop(N - 1)
                    end
            end
    end)(
        50
    ),

    ?assertEqual(GrainPid, GrainPid2),
    ?assert(partisan:is_process_alive(GrainPid)),

    ?assertEqual({ok, partisan:node()}, test_grain:node(Grain)),
    timer:sleep(20),

    _Pinger =
        spawn(fun() ->
            put(req_type, leave_timer),
            [
                begin
                    timer:sleep(6),
                    _Ct = (catch test_grain:activated_counter(GrainPid))
                    % ~60 ms
                end
             || _ <- lists:seq(1, 10)
            ]
        end),
    timer:sleep(60),

    %% this should have died at some point because of a badmatch after the lease expires
    %% ?assertEqual(false, is_process_alive(Pinger)),  % can't get this to behave
    ?assertMatch({'EXIT', _}, (catch test_grain:activated_counter(GrainPid))),

    ok.

exit_notfound(_Config) ->
    %% activate returning {error, notfound} is given special treatment and
    %% results in an ignore from the statem and an `exit({noproc, notfound})`
    %% from `erleans_grain`
    GrainRef = erleans:get_grain(notfound_grain, <<"notfound-grain-1">>),
    ?assertExit({noproc, notfound}, notfound_grain:anything(GrainRef)).

%% Pauses a grain in its final save and requests it again. The new activation must
%% load what the old one saved.
request_during_save_sees_saved_state(_Config) ->
    GrainRef = erleans:get_grain(test_grain, <<"saving">>),
    ?assertEqual({ok, 0}, test_grain:deactivated_counter(GrainRef)),

    Self = self(),
    meck:new(erleans_provider_ets, [passthrough]),
    meck:expect(erleans_provider_ets, update, fun(Type, Name, Id, State, ETag, NewETag) ->
        Self ! {saving, self()},
        receive
            continue -> meck:passthrough([Type, Name, Id, State, ETag, NewETag])
        after 10000 ->
            %% Do not block the shutdown if the test case fails
            {error, test_timeout}
        end
    end),
    try
        ok = erleans_grain:deactivate(GrainRef),
        Saving =
            receive
                {saving, Pid} -> Pid
            after 5000 -> ct:fail(not_saving)
            end,

        spawn_link(fun() -> Self ! {reply, test_grain:deactivated_counter(GrainRef)} end),
        %% No reply can be correct before the save has finished
        receive
            {reply, Early} -> ct:fail({replied_before_save, Early})
        after 300 -> ok
        end,

        Saving ! continue,
        receive
            {reply, Reply} -> ?assertEqual({ok, 1}, Reply)
        after 5000 -> ct:fail(no_reply)
        end
    after
        meck:unload(erleans_provider_ets)
    end.

%% The grain is still registered when the save fails
failed_save_unregisters_grain(_Config) ->
    GrainRef = erleans:get_grain(test_grain, <<"failed-save">>),
    {ok, _} = test_grain:node(GrainRef),
    meck:new(erleans_provider_ets, [passthrough]),
    meck:expect(erleans_provider_ets, update, fun(_, _, _, _, _, _) -> {error, failed} end),
    try
        ok = erleans_grain:deactivate(GrainRef),
        ?until_match([], erleans_pm:lookup(GrainRef), 5)
    after
        meck:unload(erleans_provider_ets)
    end,
    ?assertEqual({ok, 2}, test_grain:activated_counter(GrainRef)).

%% Random interleavings of local calls and deactivations. Does not cover casts,
%% which can be lost, or remote callers.
calls_racing_deactivation(_Config) ->
    GrainRef = erleans:get_grain(test_grain, <<"racing">>),
    Self = self(),
    Count = 5000,
    lists:foreach(
        fun(N) ->
            N rem 20 == 0 andalso erleans_grain:deactivate(GrainRef),
            spawn_link(fun() ->
                Self ! {result, catch_exit(fun() -> test_grain:node(GrainRef) end)}
            end)
        end,
        lists:seq(1, Count)
    ),
    Results = [
        receive
            {result, R} -> R
        after 10000 -> timeout
        end
     || _ <- lists:seq(1, Count)
    ],
    ?assertEqual([], [R || R <- Results, R =/= {ok, partisan:node()}]).

catch_exit(Fun) ->
    try
        Fun()
    catch
        exit:Reason -> {exit, Reason}
    end.

%% The grain terminates after the caller has looked it up. Local grains only.
call_retried_if_grain_is_gone(_Config) ->
    GrainRef = erleans:get_grain(test_grain, <<"gone">>),
    Dead = spawn(fun() -> ok end),
    ?until_match(false, is_process_alive(Dead), 5),
    DeadRef = partisan_remote_ref:from_term(Dead),

    meck:new(erleans_pm, [passthrough]),
    meck:expect(erleans_pm, whereis_name, 1, meck:seq([DeadRef, meck:passthrough()])),
    try
        ?assertEqual({ok, partisan:node()}, test_grain:node(GrainRef)),
        ?assertEqual(2, meck:num_calls(erleans_pm, whereis_name, 1))
    after
        meck:unload(erleans_pm)
    end.

%% The request was delivered, so retrying could handle it twice
call_not_retried_if_grain_crashes(_Config) ->
    GrainRef = erleans:get_grain(test_grain, <<"crashes">>),
    {ok, _} = test_grain:node(GrainRef),
    meck:new(erleans_pm, [passthrough]),
    try
        ?assertExit(_, erleans_grain:call(GrainRef, unknown_request)),
        ?assertEqual(1, meck:num_calls(erleans_pm, whereis_name, 1))
    after
        meck:unload(erleans_pm)
    end.

%% spawn a bunch of procs making calls to the same unactivated grain
%% checks that the same local single activation is used for each request
local_activations(_Config) ->
    application:set_env(erleans, deactivate_after, 50000),

    Grain1 = erleans:get_grain(test_grain, <<"local-activations-grain1">>),

    Self = self(),
    lists:foreach(
        fun(_) ->
            erlang:spawn_link(
                fun() ->
                    {ok, N} = test_grain:call_counter(Grain1),
                    Self ! N
                end
            )
        end,
        lists:seq(1, 10)
    ),
    (fun
        F(10) ->
            ok;
        F(N) ->
            receive
                X when X =:= N ->
                    F(N + 1)
            after 5000 ->
                error(loop_timeout)
            end
    end)(
        0
    ).

deactivate_request(_Config) ->
    GrainRef = erleans:get_grain(test_grain, <<"deactivate_request_grain">>),
    {ok, 0} = test_grain:call_counter(GrainRef),
    %% Grain should have beend activated and registered

    PidRef = erleans_pm:whereis_name(GrainRef),
    Node = partisan:node(),
    ?assertMatch([Node | _PidStr], PidRef),

    ?assertMatch(ok, erleans_grain:deactivate(GrainRef)),
    timer:sleep(application:get_env(erleans, deactivate_after, 50000 * 2)),
    ?assertMatch(undefined, erleans_pm:whereis_name(GrainRef)),
    ?assertMatch({error, _}, erleans_grain:deactivate(GrainRef)).
