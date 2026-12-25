-module(nova_storage_fake_s3).
-moduledoc "Single-threaded HTTP listener that records requests for the S3 adapter tests.".

-export([start/0, stop/1, port/1, set_response/2, set_response/3, request/0, verify/3]).

-spec start() -> pid().
start() ->
    Owner = self(),
    Pid = spawn_link(fun() -> init(Owner) end),
    receive
        {Pid, listening} -> Pid
    end.

-spec stop(pid()) -> ok.
stop(Pid) ->
    unlink(Pid),
    exit(Pid, kill),
    ok.

-spec port(pid()) -> inet:port_number().
port(Pid) ->
    Pid ! {port, self()},
    receive
        {Pid, port, Port} -> Port
    end.

-spec set_response(pid(), {pos_integer(), [{binary(), binary()}], binary()}) -> ok.
set_response(Pid, Response) ->
    set_response(Pid, default, Response).

-spec set_response(pid(), binary() | default, {pos_integer(), [{binary(), binary()}], binary()}) ->
    ok.
set_response(Pid, Method, Response) ->
    Pid ! {set_response, Method, Response},
    ok.

-spec request() -> map().
request() ->
    receive
        {fake_s3_request, Req} -> Req
    after 5000 -> error(no_request)
    end.

-spec verify(map(), binary(), binary()) -> boolean().
verify(#{method := Method, path := Path, query := Query, headers := Headers}, Secret, Region) ->
    #{~"authorization" := Auth, ~"x-amz-date" := AmzDate} = Headers,
    [_, Rest] = binary:split(Auth, ~"Credential="),
    [Credential, SignedPart, SigPart] = binary:split(Rest, ~", ", [global]),
    [_AccessKey, Date, Region, Service, ~"aws4_request"] = binary:split(Credential, ~"/", [global]),
    <<"SignedHeaders=", SignedHeaders/binary>> = SignedPart,
    <<"Signature=", Signature/binary>> = SigPart,
    Names = binary:split(SignedHeaders, ~";", [global]),
    CanonicalHeaders = iolist_to_binary([
        [N, $:, string:trim(maps:get(N, Headers)), $\n]
     || N <- Names
    ]),
    CanonicalRequest = iolist_to_binary([
        Method,
        $\n,
        Path,
        $\n,
        canonical_query(Query),
        $\n,
        CanonicalHeaders,
        $\n,
        SignedHeaders,
        $\n,
        maps:get(~"x-amz-content-sha256", Headers)
    ]),
    Scope = iolist_to_binary([Date, $/, Region, $/, Service, ~"/aws4_request"]),
    Hash = binary:encode_hex(crypto:hash(sha256, CanonicalRequest), lowercase),
    StringToSign = iolist_to_binary([~"AWS4-HMAC-SHA256\n", AmzDate, $\n, Scope, $\n, Hash]),
    Key = hmac_chain(<<"AWS4", Secret/binary>>, [Date, Region, Service, ~"aws4_request"]),
    Expected = binary:encode_hex(crypto:mac(hmac, sha256, Key, StringToSign), lowercase),
    Expected =:= Signature.

hmac_chain(Key, []) ->
    Key;
hmac_chain(Key, [Part | Rest]) ->
    hmac_chain(crypto:mac(hmac, sha256, Key, Part), Rest).

canonical_query(<<>>) ->
    <<>>;
canonical_query(Query) ->
    Pairs = [
        case binary:split(P, ~"=") of
            [K, V] -> {K, V};
            [K] -> {K, <<>>}
        end
     || P <- binary:split(Query, ~"&", [global])
    ],
    iolist_to_binary(lists:join($&, [[K, $=, V] || {K, V} <- lists:sort(Pairs)])).

init(Owner) ->
    {ok, Listen} = gen_tcp:listen(0, [
        binary, {packet, http_bin}, {active, false}, {reuseaddr, true}, {ip, {127, 0, 0, 1}}
    ]),
    Owner ! {self(), listening},
    Self = self(),
    spawn_link(fun() -> accept(Listen, Self) end),
    loop(Owner, Listen, #{default => {200, [], <<>>}}).

loop(Owner, Listen, Responses) ->
    receive
        {port, From} ->
            {ok, Port} = inet:port(Listen),
            From ! {self(), port, Port},
            loop(Owner, Listen, Responses);
        {set_response, Method, New} ->
            loop(Owner, Listen, Responses#{Method => New});
        {request, #{method := Method} = Req, From} ->
            Owner ! {fake_s3_request, Req},
            Default = maps:get(default, Responses),
            From ! {response, maps:get(Method, Responses, Default)},
            loop(Owner, Listen, Responses)
    end.

accept(Listen, Server) ->
    {ok, Sock} = gen_tcp:accept(Listen),
    Req = read_request(Sock),
    Server ! {request, Req, self()},
    receive
        {response, {Status, Headers, Body}} ->
            Length =
                case lists:keymember(~"content-length", 1, Headers) of
                    true -> [];
                    false -> [{~"content-length", integer_to_binary(byte_size(Body))}]
                end,
            Lines = [[N, ~": ", V, ~"\r\n"] || {N, V} <- Headers ++ Length],
            ok = gen_tcp:send(Sock, [
                ~"HTTP/1.1 ",
                integer_to_binary(Status),
                ~" X\r\n",
                Lines,
                ~"connection: close\r\n\r\n",
                Body
            ]),
            gen_tcp:close(Sock)
    end,
    accept(Listen, Server).

read_request(Sock) ->
    {ok, {http_request, Method, {abs_path, <<_/binary>> = Target}, _}} = gen_tcp:recv(Sock, 0),
    Headers = read_headers(Sock, #{}),
    ok = inet:setopts(Sock, [{packet, raw}]),
    Body =
        case binary_to_integer(maps:get(~"content-length", Headers, ~"0")) of
            0 ->
                <<>>;
            Len ->
                {ok, B} = gen_tcp:recv(Sock, Len),
                B
        end,
    {Path, Query} =
        case binary:split(Target, ~"?") of
            [P, Q] -> {P, Q};
            [P] -> {P, <<>>}
        end,
    #{
        method => to_bin(Method),
        path => Path,
        query => Query,
        headers => Headers,
        body => Body
    }.

read_headers(Sock, Acc) ->
    case gen_tcp:recv(Sock, 0) of
        {ok, {http_header, _, Name, _, Value}} ->
            read_headers(Sock, Acc#{string:lowercase(to_bin(Name)) => Value});
        {ok, http_eoh} ->
            Acc
    end.

to_bin(A) when is_atom(A) -> atom_to_binary(A);
to_bin(B) when is_binary(B) -> B.
