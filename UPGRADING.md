# Upgrading

## 3.11.0

### Document IDs that contain a space

Earlier versions sent a space in a document ID as `+`, and the server stored it as a literal plus sign: `client.index()` with the ID `a b` created the document `a+b`. The get, update, delete and explain requests made the same replacement, so they found that document again, while bulk requests used the ID as given.

From 3.11.0 a space is sent as `%20`, so `a b` is stored and looked up as `a b`. Documents that an earlier version stored with `client.index()` or `client.update()` keep the ID `a+b`. Look them up under that ID, or index them again.

The same applies to the names of pipelines and stored scripts. The names of indices, index templates, repositories and snapshots must not contain a space, so a request to create one with a space now fails. Address one that an earlier version created by the name with the plus sign.

### HTTP error responses

Earlier versions did not check the HTTP status of a response, and many requests returned an empty or wrong result for an error. From 3.11.0 a status of 400 or higher is passed to the listener as an `OpenSearchException` with that status, or thrown by `actionGet()`. For example, `prepareGetIndex()` for a missing index returned an index named `error`, and `prepareGetSettings()` returned no settings. Both now fail with `NOT_FOUND`.

Responses that are not errors are read as before: a missing document, alias, pipeline or legacy index template is an empty result, and a search with failed shards returns the hits of the other shards.

### TLS settings

Every certificate in the file of `http.ssl.certificate_authorities` is trusted. Earlier versions read only the first one. Remove the certificates that you do not want to trust.

### JSON of range queries

Range queries are written with `gt`, `gte`, `lt` and `lte` instead of `from`, `to`, `include_lower` and `include_upper`, which Elasticsearch 9 rejects. The meaning is the same. Update code that compares the JSON of a query.

### Statistics

The indices stats, cluster stats, workload management, remote store and segment replication APIs return the values of the server. Earlier versions returned them without most of the values. The indices stats API always requests the statistics of each shard, so its response is larger on a cluster with many shards.

In the node statistics, the merges are filled, and the throttle time of the recoveries is correct. Earlier versions read its milliseconds as nanoseconds. A request for all metrics (`all()`) also returns the statistics of the indices, and works with every supported server.
