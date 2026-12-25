-module(nova_storage_local_meta_SUITE).

-export([all/0, init_per_suite/1, end_per_suite/1]).
-export([unknown_meta_keys_create_no_atoms/1]).

-include_lib("common_test/include/ct.hrl").

all() ->
    [unknown_meta_keys_create_no_atoms].

init_per_suite(Config) ->
    Root = filename:join(?config(priv_dir, Config), "meta_store"),
    ok = filelib:ensure_path(Root),
    _ = application:load(nova_storage),
    application:set_env(nova_storage, stores, #{
        meta => #{adapter => nova_storage_local, root => Root}
    }),
    {ok, _} = application:ensure_all_started(nova_storage),
    [{root, Root} | Config].

end_per_suite(_Config) ->
    ok = application:stop(nova_storage).

unknown_meta_keys_create_no_atoms(Config) ->
    Root = ?config(root, Config),
    {ok, _} = nova_storage:put(meta, ~"m.txt", ~"x", #{content_type => ~"text/plain"}),
    [MetaPath] = filelib:wildcard(filename:join([Root, "*", "*.meta"])),
    {ok, Bin} = file:read_file(MetaPath),
    Name = ~"nova_storage_suite_never_an_atom",
    #{} = Stored = json:decode(Bin),
    ok = file:write_file(MetaPath, json:encode(Stored#{Name => ~"v"})),
    {ok, Meta} = nova_storage:head(meta, ~"m.txt"),
    ~"m.txt" = maps:get(key, Meta),
    ~"text/plain" = maps:get(content_type, Meta),
    true = lists:all(fun erlang:is_atom/1, maps:keys(Meta)),
    try binary_to_existing_atom(Name) of
        _ -> ct:fail(atom_created)
    catch
        error:badarg -> ok
    end.
