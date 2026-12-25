-module(nova_storage_adapter).
-moduledoc """
Behaviour for nova_storage adapters.

Each adapter owns its own process and holds an opaque `State` that
`nova_storage` passes back to subsequent callbacks verbatim. All time
values are in milliseconds. All sizes are in bytes.

## Streaming

`put` may receive `Body` as `iodata()` (small objects) or `{stream, ChunkFun}`
where `ChunkFun` is `fun(() -> {chunk, binary()} | eof | {error, term()})`.

Callbacks run in the process that called `nova_storage`, not in the
adapter's own process. The bundled adapters call `ChunkFun` once per chunk,
each time in a short-lived process linked to the caller, and give up with
`{stream_timeout, Timeout}` when a call takes longer than `chunk_timeout`.
A `ChunkFun` that relies on its own process dictionary or mailbox will
therefore not see the caller's.

`get_stream` returns a `ChunkFun` that the caller pulls from until `eof`.

## ETag

The `etag` field in `object_meta()` is adapter-defined. For S3, it equals the
content MD5 only for single-part uploads; multipart uploads use a different
scheme. Treat `etag` as an opaque change indicator, not a content hash.
""".

-doc "Object key. An opaque binary; adapters decide how it maps to a path or URL.".
-type key() :: binary().
-doc """
Object body passed to `c:put/4`.

Either `iodata()` held in memory, or `{stream, ChunkFun}` where the adapter
pulls chunks from `ChunkFun` until it returns `eof`.
""".
-type body() :: iodata() | {stream, chunk_fun()}.
-doc """
Pull-based chunk producer.

Each call returns the next `{chunk, Data}`, `eof` when the stream is
exhausted, or `{error, Reason}` to abort the transfer.
""".
-type chunk_fun() :: fun(() -> {chunk, binary()} | eof | {error, term()}).
-doc """
Options for `c:put/4`.

- `content_type`: MIME type of the body. `nova_storage:put/4` requires it.
- `user_meta`: free-form binary key/value pairs stored with the object.
- `chunk_timeout`: maximum time in milliseconds to wait for each call to a
  streaming body's `ChunkFun`.
""".
-type put_opts() :: #{
    content_type => binary(),
    user_meta => #{binary() => binary()},
    chunk_timeout => non_neg_integer()
}.
-doc """
Options for `c:sign_url/4`.

- `expires_in`: lifetime of the signed URL in seconds.
- `content_type`: content type the signed request is meant for.
""".
-type sign_opts() :: #{
    expires_in => non_neg_integer(),
    content_type => binary()
}.
-doc """
Options for `c:list/3`.

- `cursor`: the cursor returned by a previous `c:list/3` call; omit it to
  start from the beginning.
- `limit`: maximum number of entries to return in one page.
""".
-type list_opts() :: #{
    cursor => binary() | done,
    limit => pos_integer()
}.
-doc """
Metadata describing a stored object.

`key` and `size` (bytes) are always present. `last_modified` is a Unix time
in milliseconds. `etag` is an adapter-defined change indicator, not a content
hash. `user_meta` holds the pairs given in `put_opts()`.
""".
-type object_meta() :: #{
    key := key(),
    size := non_neg_integer(),
    content_type => binary(),
    etag => binary(),
    last_modified => non_neg_integer(),
    user_meta => #{binary() => binary()}
}.

-export_type([key/0, body/0, chunk_fun/0, put_opts/0, sign_opts/0, list_opts/0, object_meta/0]).

-doc """
Start the adapter process for the store `Name`.

Called by the nova_storage supervisor with the store's configuration map
from the `stores` application environment, including the `adapter` key.
The started process must register the store with the registry, calling
`nova_storage_registry:register(Name, Module, State)` from its own
`init/1`. `State` is the value `nova_storage` later passes to every other
callback. The registry monitors the calling process and drops the store
when it exits.
""".
-callback start_link(Name :: atom(), Opts :: map()) -> {ok, pid()} | {error, term()}.
-doc """
Store `Body` under `Key`, replacing any existing object.

Called in the process that called `nova_storage:put/4`, after the
`content_type` and `max_size` checks have passed. Must consume a
`{stream, ChunkFun}` body until `eof` and honour `chunk_timeout` in `Opts`.
Returns the metadata of the stored object.
""".
-callback put(Key :: key(), Body :: body(), Opts :: put_opts(), State :: term()) ->
    {ok, object_meta()} | {error, term()}.
-doc """
Read the whole object stored under `Key`.

Returns the body and its metadata, or `not_found` when no object exists.
""".
-callback get(Key :: key(), State :: term()) ->
    {ok, iodata(), object_meta()} | not_found | {error, term()}.
-doc """
Open the object stored under `Key` for streaming reads.

Returns a `chunk_fun()` the caller pulls from until `eof`, together with the
object metadata, or `not_found` when no object exists. The adapter should
release any resource held by the stream once it returns `eof` or an error.
""".
-callback get_stream(Key :: key(), State :: term()) ->
    {ok, chunk_fun(), object_meta()} | not_found | {error, term()}.
-doc "Return the metadata of the object under `Key` without reading the body, or `not_found`.".
-callback head(Key :: key(), State :: term()) -> {ok, object_meta()} | not_found | {error, term()}.
-doc """
Delete the object under `Key`.

Deleting a key that does not exist should return `ok`.
""".
-callback delete(Key :: key(), State :: term()) -> ok | {error, term()}.
-doc """
Copy the object under `Source` to `Dest` within the same store.

Returns the metadata of the new object.
""".
-callback copy(Source :: key(), Dest :: key(), State :: term()) ->
    {ok, object_meta()} | {error, term()}.
-doc "Return whether an object exists under `Key`.".
-callback exists(Key :: key(), State :: term()) -> boolean() | {error, term()}.
-doc """
Return a pre-signed URL that grants `Method` access to `Key` without
further credentials.

Adapters that cannot sign URLs return `{error, not_supported}` or another
error term.
""".
-callback sign_url(
    Key :: key(),
    Method :: get | put,
    Opts :: sign_opts(),
    State :: term()
) -> {ok, binary()} | {error, term()}.
-doc """
List objects whose key starts with `Prefix`, one page at a time.

Returns the metadata of up to `limit` objects and a cursor. Pass the cursor
back as `cursor` in `Opts` to fetch the next page; `done` means there are no
more pages. An empty `Prefix` matches every key.
""".
-callback list(Prefix :: binary(), Opts :: list_opts(), State :: term()) ->
    {ok, [object_meta()], Cursor :: binary() | done} | {error, term()}.
