# Future work

Each section describes a planned change. Sections should be tagged,
for easy reference, and end with a detailled and numbered task list.

## rethink job processing

Current job processing is complicated and has proven fragile.
This needs some re-thinking.

Initial plan:
1. store jobs in the database in JOB_TABLE with key PathId and type JobTableEntry. JobTableEntry contains the dirty index that corresponds to its last update.
2. process the content of the dirty table, create jobs (using the same logic as build_job in engine.rs) and then clear the dirty entries. Switch engine.rs to reading and updating the JobTableEntry
3. eliminate the dirty tables entirely, replacing them with a set of PathIds kept in-memory and used to add entries to JobTableEntry in a before_commit

## upgrade to redb 3 {#redb3}

Upgrade redb to version 3.

## ignore mark replaces exclude {#ignore}

Introduce the mark "ignore". Ignored files:
 - won't be returned by the filesystem, neither as local nor as remote
 - won't be preindexed or indexed
 - won't be downloaded, realized or unrealized

They'll still be stored as peer files.

Changing this mark to something else than ignore will mean choosing a
default remote version if there are more than one.

Use this mark to replace exclude.

## configure "auth" logs {#logauth}

setup configuration so that connection attempts and auth error/accept
can easily be singled out.

Currently connection attempts appear as, for example:

```
...DEBUG realize_network::network] 199.45.155.104:49506: connection rejected: received corrupt message of type InvalidContentType
```

## Trim history {#trimhistory}

Decide on rules for trimming history.

## Support accessing large files without storing them {#largedl}

Currently, when accessing remote files, the data is always downloaded.
If the file is kept as long as it's open, even if it's too large to
fit in the working area. That's wrong.

## Switch from file to dir and back {#filetodir}

Test and document what happens if the same name is a directory on some
peers and a file in others.

## IPV6 + IPV4 {#ipv64}

Localhost is currently resolved to ipv6 address, which isn't what's
expected in the tests, so all tests use 127.0.0.1.

This isn't right; it should be possible to specify localhost (or any
address that resolves to both an ipv6 address and an ipv4 address) and
have it work normally (try ipv6, fallback to ipv4).

This is normally automatic, I expect, but the custom transformation to
SocketAddr screws that up.

## Compression {#compress}

Implement compression at the network connection level.

This won't help much for files that are already compressed (audio or
video).
