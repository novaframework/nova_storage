-module(nova_storage_s3_copy_SUITE).

-export([
    all/0,
    init_per_suite/1,
    end_per_suite/1,
    init_per_testcase/2,
    end_per_testcase/2
]).
-export([copy_meta_describes_destination/1]).

-include_lib("common_test/include/ct.hrl").

all() ->
    [copy_meta_describes_destination].

init_per_suite(Config) ->
    true = os:putenv("NOVA_STORAGE_S3_COPY_AK", "AKIDEXAMPLE"),
    true = os:putenv("NOVA_STORAGE_S3_COPY_SK", "SECRET"),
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
    {ok, _} = nova_storage_sup:start_store(s3copy, #{
        adapter => nova_storage_s3,
        bucket => ~"bucket",
        region => ~"us-east-1",
        endpoint => Endpoint,
        addressing_style => path,
        access_key => "NOVA_STORAGE_S3_COPY_AK",
        secret_key => "NOVA_STORAGE_S3_COPY_SK"
    }),
    [{server, Server} | Config].

end_per_testcase(_, Config) ->
    ok = nova_storage_sup:stop_store(s3copy),
    nova_storage_fake_s3:stop(?config(server, Config)).

copy_meta_describes_destination(Config) ->
    Server = ?config(server, Config),
    nova_storage_fake_s3:set_response(
        Server, ~"PUT", {200, [{~"content-type", ~"application/xml"}], copy_body()}
    ),
    nova_storage_fake_s3:set_response(Server, ~"HEAD", {
        200,
        [
            {~"content-type", ~"image/png"},
            {~"content-length", ~"1234"},
            {~"etag", ~"\"dest-etag\""}
        ],
        <<>>
    }),
    {ok, Meta} = nova_storage:copy(s3copy, ~"src.png", ~"dest.png"),
    ~"dest.png" = maps:get(key, Meta),
    1234 = maps:get(size, Meta),
    ~"image/png" = maps:get(content_type, Meta),
    ~"\"dest-etag\"" = maps:get(etag, Meta).

copy_body() ->
    ~"<?xml version=\"1.0\" encoding=\"UTF-8\"?><CopyObjectResult><ETag>\"dest-etag\"</ETag></CopyObjectResult>".
