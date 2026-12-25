-module(nova_storage_local).
-moduledoc """
Filesystem adapter for `nova_storage`.

Stores objects as `Root/<2-char-shard>/<url-encoded-key>` with a sidecar
metadata file `<file>.meta` containing JSON.

## Configuration

`root` (required) is the directory objects are stored in. On start the
directory is created if missing and leftover `.tmp` files under it are
deleted.

## Atomicity

Writes go through temporary files and renames:

1. Write metadata to `<file>.meta.tmp`.
2. Write body to `<file>.tmp` (fsynced for streaming bodies only).
3. Rewrite `<file>.meta.tmp` with the final size.
4. Rename the body file (atomic on the same filesystem).
5. Rename the metadata file (atomic on the same filesystem).

Metadata writes are not fsynced, so a power loss can lose a recent write.
A crash before step 4 leaves only `.tmp` files, which are deleted on
startup. A crash between steps 4 and 5 leaves the new body next to the
previous metadata file: a new key then reads as `not_found`, and an
overwritten key reads the new body with the old metadata. `get/2` returns
`{error, corrupt}` only when the metadata file exists but the body does
not.

## Streaming

`put` with `{stream, ChunkFun}` pulls chunks synchronously and writes each
to the body file. `get_stream` opens the file and returns a chunk fun that
reads 64KiB blocks until EOF.

## Signed URLs

`nova_storage_local` does not support `sign_url`; returns `{error, not_supported}`.
For local pre-signing in dev, use the S3 adapter against a Minio container.
""".

-behaviour(gen_server).
-behaviour(nova_storage_adapter).

-export([start_link/2]).
-export([put/4, get/2, get_stream/2, head/2, delete/2, copy/3, exists/2, sign_url/4, list/3]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).

-define(CHUNK_SIZE, 65_536).

-record(state, {name :: atom(), root :: file:filename_all()}).
-record(handle, {name :: atom(), root :: binary()}).

-doc false.
start_link(Name, Opts) ->
    gen_server:start_link(?MODULE, {Name, Opts}, []).

-doc """
Write `Body` to disk under `Key`.

`content_type` defaults to `application/octet-stream` and `chunk_timeout`
to 30000 ms. Each streaming chunk is fetched in a short-lived linked
process. The metadata, including an `etag` (quoted hex MD5 of the body),
is stored alongside the body and returned unchanged by later `get/2` and
`head/2` calls.

Never returns an error tuple: a failed file operation raises a `badmatch`
error, a chunk error raises `{stream_error, Reason}` and a chunk timeout
raises `{stream_timeout, Timeout}`.
""".
-spec put(
    nova_storage_adapter:key(),
    nova_storage_adapter:body(),
    nova_storage_adapter:put_opts(),
    #handle{}
) ->
    {ok, nova_storage_adapter:object_meta()}.
put(Key, Body, Opts, #handle{root = Root}) ->
    Path = object_path(Root, Key),
    MetaPath = meta_path(Path),
    ok = ensure_dir(Path),
    BodyTmp = <<Path/binary, ".tmp">>,
    MetaTmp = <<MetaPath/binary, ".tmp">>,
    ContentType = maps:get(content_type, Opts, <<"application/octet-stream">>),
    UserMeta = maps:get(user_meta, Opts, #{}),
    ok = write_meta(MetaTmp, build_meta(Key, 0, ContentType, undefined, UserMeta)),
    Size = write_body(BodyTmp, Body, maps:get(chunk_timeout, Opts, 30_000)),
    Meta = build_meta(Key, Size, ContentType, etag_of(BodyTmp), UserMeta),
    ok = write_meta(MetaTmp, Meta),
    ok = file:rename(BodyTmp, Path),
    ok = file:rename(MetaTmp, MetaPath),
    {ok, Meta}.

-doc """
Read the object under `Key` into memory.

Returns `{error, corrupt}` when the metadata file exists but the body
file does not, or when the metadata file is not a JSON object, an error
tuple when either file cannot be read, and `not_found` when there is no
metadata file.
""".
-spec get(nova_storage_adapter:key(), #handle{}) ->
    {ok, binary(), nova_storage_adapter:object_meta()} | not_found | {error, term()}.
get(Key, #handle{root = Root}) ->
    Path = object_path(Root, Key),
    case read_meta(meta_path(Path)) of
        {ok, Meta} ->
            case file:read_file(Path) of
                {ok, Body} -> {ok, Body, Meta};
                {error, enoent} -> {error, corrupt};
                {error, _} = E -> E
            end;
        not_found ->
            not_found;
        {error, _} = MetaErr ->
            MetaErr
    end.

-doc false.
get_stream(Key, #handle{root = Root}) ->
    Path = object_path(Root, Key),
    case read_meta(meta_path(Path)) of
        {ok, Meta} ->
            case file:open(Path, [read, binary, raw]) of
                {ok, IoDev} ->
                    Fun = fun() ->
                        case file:read(IoDev, ?CHUNK_SIZE) of
                            {ok, Data} ->
                                {chunk, Data};
                            eof ->
                                _ = file:close(IoDev),
                                eof;
                            {error, _} = ReadErr ->
                                _ = file:close(IoDev),
                                ReadErr
                        end
                    end,
                    {ok, Fun, Meta};
                {error, enoent} ->
                    {error, corrupt};
                {error, _} = E ->
                    E
            end;
        not_found ->
            not_found;
        {error, _} = MetaErr ->
            MetaErr
    end.

-doc """
Read the metadata file for `Key`.

Returns `{error, corrupt}` when the metadata file is not a JSON object.
""".
-spec head(nova_storage_adapter:key(), #handle{}) ->
    {ok, nova_storage_adapter:object_meta()} | not_found | {error, term()}.
head(Key, #handle{root = Root}) ->
    Path = object_path(Root, Key),
    read_meta(meta_path(Path)).

-doc "Delete the body and metadata files for `Key`. Always returns `ok`, including for a missing key.".
-spec delete(nova_storage_adapter:key(), #handle{}) -> ok.
delete(Key, #handle{root = Root}) ->
    Path = object_path(Root, Key),
    _ = file:delete(meta_path(Path)),
    _ = file:delete(Path),
    ok.

-doc """
Copy the body and metadata of `Source` to `Dest`.

The copy keeps the source metadata, including `last_modified`, with `key`
set to `Dest`. Returns `{error, not_found}` when `Source` does not exist
and the metadata read error when its metadata file is corrupt or
unreadable.
""".
-spec copy(nova_storage_adapter:key(), nova_storage_adapter:key(), #handle{}) ->
    {ok, nova_storage_adapter:object_meta()} | {error, term()}.
copy(Source, Dest, #handle{root = Root}) ->
    SrcPath = object_path(Root, Source),
    DestPath = object_path(Root, Dest),
    ok = ensure_dir(DestPath),
    case read_meta(meta_path(SrcPath)) of
        {ok, Meta} ->
            case file:copy(SrcPath, DestPath) of
                {ok, _} ->
                    DestMeta = Meta#{key => Dest},
                    _ = file:write_file(meta_path(DestPath), encode_meta(DestMeta)),
                    {ok, DestMeta};
                {error, _} = E ->
                    E
            end;
        not_found ->
            {error, not_found};
        {error, _} = MetaErr ->
            MetaErr
    end.

-doc "Return whether a metadata file exists for `Key`.".
-spec exists(nova_storage_adapter:key(), #handle{}) -> boolean().
exists(Key, #handle{root = Root}) ->
    Path = object_path(Root, Key),
    filelib:is_regular(meta_path(Path)).

-doc "Not supported by this adapter. Always returns `{error, not_supported}`.".
-spec sign_url(nova_storage_adapter:key(), get | put, nova_storage_adapter:sign_opts(), term()) ->
    {error, not_supported}.
sign_url(_Key, _Method, _Opts, _State) ->
    {error, not_supported}.

-doc """
List objects whose key starts with `Prefix`, sorted by key.

Reads every metadata file under the root on each call. `limit` defaults to
1000. The returned cursor is the last key of the page, or `done` when no
keys remain.
""".
-spec list(binary(), nova_storage_adapter:list_opts(), #handle{}) ->
    {ok, [nova_storage_adapter:object_meta()], binary() | done}.
list(Prefix, Opts, #handle{root = Root}) ->
    Limit = maps:get(limit, Opts, 1000),
    Cursor = maps:get(cursor, Opts, undefined),
    AllKeys = walk_keys(Root),
    Filtered = [K || K <- AllKeys, has_prefix(K, Prefix)],
    AfterCursor = drop_through_cursor(Filtered, Cursor),
    {Page, Rest} = take(AfterCursor, Limit),
    Metas = lists:filtermap(
        fun(K) ->
            case read_meta(meta_path(object_path(Root, K))) of
                {ok, M} -> {true, M};
                _ -> false
            end
        end,
        Page
    ),
    NextCursor =
        case Rest of
            [] -> done;
            _ -> lists:last(Page)
        end,
    {ok, Metas, NextCursor}.

-doc false.
init({Name, Opts}) ->
    <<_/binary>> = Root = unicode:characters_to_binary(maps:get(root, Opts)),
    ok = filelib:ensure_path(Root),
    _ = reap_tmp_files(Root),
    Handle = #handle{name = Name, root = Root},
    ok = nova_storage_registry:register(Name, ?MODULE, Handle),
    {ok, #state{name = Name, root = Root}}.

-doc false.
handle_call(_, _, S) -> {reply, {error, unknown_call}, S}.
-doc false.
handle_cast(_, S) -> {noreply, S}.
-doc false.
handle_info(_, S) -> {noreply, S}.

%% Internal

object_path(Root, Key) ->
    Encoded = encode_key(Key),
    Shard = shard_for(Key),
    filename:join([Root, Shard, Encoded]).

meta_path(Path) ->
    <<Path/binary, ".meta">>.

shard_for(Key) ->
    <<H:8, _/binary>> = crypto:hash(sha256, Key),
    list_to_binary(io_lib:format("~2.16.0b", [H])).

encode_key(Key) ->
    iolist_to_binary([encode_byte(B) || <<B>> <= Key]).

encode_byte(B) when
    (B >= $A andalso B =< $Z);
    (B >= $a andalso B =< $z);
    (B >= $0 andalso B =< $9);
    B =:= $-;
    B =:= $.;
    B =:= $_;
    B =:= $~
->
    <<B>>;
encode_byte(B) ->
    list_to_binary(io_lib:format("%~2.16.0B", [B])).

ensure_dir(Path) ->
    filelib:ensure_dir(Path).

write_meta(Path, Meta) ->
    file:write_file(Path, encode_meta(Meta)).

build_meta(Key, Size, ContentType, Etag, UserMeta) ->
    Base = #{
        key => Key,
        size => Size,
        content_type => ContentType,
        last_modified => erlang:system_time(millisecond),
        user_meta => UserMeta
    },
    case Etag of
        undefined -> Base;
        _ -> Base#{etag => Etag}
    end.

encode_meta(Meta) ->
    iolist_to_binary(json:encode(Meta)).

read_meta(Path) ->
    case file:read_file(Path) of
        {ok, Bin} ->
            try json:decode(Bin) of
                Map when is_map(Map) -> {ok, atomize_meta(Map)};
                _ -> {error, corrupt}
            catch
                _:_ -> {error, corrupt}
            end;
        {error, enoent} ->
            not_found;
        {error, _} = E ->
            E
    end.

atomize_meta(Map) ->
    #{
        Atom => maps:get(Bin, Map)
     || {Bin, Atom} <- [
            {~"key", key},
            {~"size", size},
            {~"content_type", content_type},
            {~"etag", etag},
            {~"last_modified", last_modified},
            {~"user_meta", user_meta}
        ],
        is_map_key(Bin, Map)
    }.

write_body(Path, Body, _Timeout) when is_binary(Body); is_list(Body) ->
    ok = file:write_file(Path, Body),
    iolist_size(Body);
write_body(Path, {stream, ChunkFun}, Timeout) ->
    {ok, IoDev} = file:open(Path, [write, binary, raw]),
    Size = stream_loop(IoDev, ChunkFun, 0, Timeout),
    ok = file:sync(IoDev),
    ok = file:close(IoDev),
    Size.

stream_loop(IoDev, ChunkFun, Acc, Timeout) ->
    case timed_call(ChunkFun, Timeout) of
        {chunk, Data} ->
            ok = file:write(IoDev, Data),
            stream_loop(IoDev, ChunkFun, Acc + byte_size(Data), Timeout);
        eof ->
            Acc;
        {error, Reason} ->
            error({stream_error, Reason});
        timeout ->
            error({stream_timeout, Timeout})
    end.

timed_call(Fun, Timeout) ->
    Self = self(),
    Ref = make_ref(),
    Pid = spawn_link(fun() -> Self ! {Ref, Fun()} end),
    receive
        {Ref, R} -> R
    after Timeout ->
        unlink(Pid),
        exit(Pid, kill),
        timeout
    end.

etag_of(Path) ->
    case file:read_file(Path) of
        {ok, Bin} ->
            Hex = binary:encode_hex(crypto:hash(md5, Bin)),
            <<"\"", Hex/binary, "\"">>;
        _ ->
            <<>>
    end.

reap_tmp_files(Root) ->
    [_ | _] = RootStr = unicode:characters_to_list(Root),
    filelib:fold_files(
        RootStr,
        ".*\\.tmp$",
        true,
        fun(F, _) ->
            _ = file:delete(F),
            ok
        end,
        ok
    ).

walk_keys(Root) ->
    [_ | _] = Pattern = unicode:characters_to_list([Root, "/*/*.meta"]),
    Files = filelib:wildcard(Pattern),
    [decode_key_from_meta(F) || F <- Files].

decode_key_from_meta(MetaPath) ->
    case file:read_file(MetaPath) of
        {ok, Bin} ->
            case json:decode(Bin) of
                #{<<"key">> := K} -> K;
                _ -> <<>>
            end;
        _ ->
            <<>>
    end.

has_prefix(_Key, <<>>) -> true;
has_prefix(Key, Prefix) -> binary:longest_common_prefix([Key, Prefix]) =:= byte_size(Prefix).

drop_through_cursor(Keys, undefined) ->
    lists:sort(Keys);
drop_through_cursor(Keys, Cursor) ->
    Sorted = lists:sort(Keys),
    lists:dropwhile(fun(K) -> K =< Cursor end, Sorted).

take([], _) -> {[], []};
take(L, N) -> lists:split(min(N, length(L)), L).
