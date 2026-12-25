# Upgrading

## 3.11.0

### Document IDs that contain a space

Earlier versions sent a space in a document ID as `+`, and the server stored it as a literal plus sign: `client.index()` with the ID `a b` created the document `a+b`. The get, update, delete and explain requests made the same replacement, so they found that document again, while bulk requests used the ID as given.

From 3.11.0 a space is sent as `%20`, so `a b` is stored and looked up as `a b`. Documents that an earlier version stored with `client.index()` or `client.update()` keep the ID `a+b`. Look them up under that ID, or index them again. The same applies to other names in a request path, such as those of pipelines, stored scripts and snapshots.
