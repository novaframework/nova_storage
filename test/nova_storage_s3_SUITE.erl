-module(nova_storage_s3_SUITE).

-export([
    all/0,
    init_per_suite/1,
    end_per_suite/1,
    init_per_testcase/2,
    end_per_testcase/2
]).
-export([
    put_plain_key/1,
    put_encodes_key/1,
    list_encodes_query/1,
    copy_encodes_source/1,
    sign_url_encodes_key/1
]).

-include_lib("common_test/include/ct.hrl").

-define(SECRET, ~"wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY").
-define(REGION, ~"us-east-1").

all() ->
    [
        put_plain_key,
        put_encodes_key,
        list_encodes_query,
        copy_encodes_source,
        sign_url_encodes_key
    ].

init_per_suite(Config) ->
    true = os:putenv("NOVA_STORAGE_S3_SUITE_AK", "AKIDEXAMPLE"),
    true = os:putenv("NOVA_STORAGE_S3_SUITE_SK", binary_to_list(?SECRET)),
    _ = application:load(nova_storage),
    application:set_env(nova_storage, stores, #{}),
    {ok, _} = application:ensure_all_started(nova_storage),
    Config.

end_per_suite(_Config) ->
    ok = application:stop(nova_storage).

init_per_testcase(_, Config) ->
    Server = nova_storage_fake_s3:start(),
    Port = nova_storage_fake_s3:port(Server),
    Endpoint = iolist_to_binary([~"http://127.0.0.1:", integer_to_binary(Port)]),
    {ok, _} = nova_storage_sup:start_store(s3, #{
        adapter => nova_storage_s3,
        bucket => ~"bucket",
        region => ?REGION,
        endpoint => Endpoint,
        addressing_style => path,
        access_key => "NOVA_STORAGE_S3_SUITE_AK",
        secret_key => "NOVA_STORAGE_S3_SUITE_SK"
    }),
    [{server, Server} | Config].

end_per_testcase(_, Config) ->
    ok = nova_storage_sup:stop_store(s3),
    nova_storage_fake_s3:stop(?config(server, Config)).

put_plain_key(_Config) ->
    {ok, _} = nova_storage:put(s3, ~"plain.txt", ~"x", #{content_type => ~"text/plain"}),
    Req = nova_storage_fake_s3:request(),
    ~"/bucket/plain.txt" = maps:get(path, Req),
    true = nova_storage_fake_s3:verify(Req, ?SECRET, ?REGION).

put_encodes_key(_Config) ->
    {ok, _} = nova_storage:put(s3, ~"dir/a b+c.txt", ~"x", #{content_type => ~"text/plain"}),
    Req = nova_storage_fake_s3:request(),
    ~"/bucket/dir/a%20b%2Bc.txt" = maps:get(path, Req),
    true = nova_storage_fake_s3:verify(Req, ?SECRET, ?REGION).

list_encodes_query(Config) ->
    nova_storage_fake_s3:set_response(?config(server, Config), {200, [], list_body()}),
    {ok, [], done} = nova_storage:list(s3, ~"dir/a b", #{cursor => ~"tok+/="}),
    Req = nova_storage_fake_s3:request(),
    Query = binary:split(maps:get(query, Req), ~"&", [global]),
    true = lists:member(~"prefix=dir%2Fa%20b", Query),
    true = lists:member(~"continuation-token=tok%2B%2F%3D", Query),
    true = nova_storage_fake_s3:verify(Req, ?SECRET, ?REGION).

copy_encodes_source(_Config) ->
    {ok, _} = nova_storage:copy(s3, ~"dir/a b", ~"dest"),
    Req = nova_storage_fake_s3:request(),
    ~"/bucket/dir/a%20b" = maps:get(~"x-amz-copy-source", maps:get(headers, Req)),
    true = nova_storage_fake_s3:verify(Req, ?SECRET, ?REGION).

sign_url_encodes_key(_Config) ->
    {ok, Url} = nova_storage:sign_url(s3, ~"dir/a b", get),
    #{path := ~"/bucket/dir/a%20b"} = uri_string:parse(Url).

list_body() ->
    ~"<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult></ListBucketResult>".
