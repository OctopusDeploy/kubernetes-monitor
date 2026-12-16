# Sweep load profile test

Measures how long the periodic replacement sweep takes while resources are
changing, against a stand-in for Octopus Server that answers slowly.

Gated behind the `memory_profile` build tag, like the
[memory profile test](memory-profile.md), so it doesn't run with the default
`kwok_integration` suite.

```sh
go test -tags=memory_profile -timeout=90m -v \
    -run TestSweepLoadProfile_91Targets \
    ./kwok_integration/
```

Each scenario:

1. Creates deployments across several namespaces in the KWOK cluster and waits
   for their pods to run. The cluster's own controllers create the ReplicaSets
   and pods.
2. Deploys some of them as application instances, spread across several
   targets that share one cluster cache. The rest are in the cache but
   monitored by nobody.
3. Changes monitored pods at a steady rate.
4. Runs one sweep through `Watcher.UpdateMonitoredResources`, with the real
   send queue, and logs `RESULT` lines: how long it took, how many messages
   Server received for the changes made, how much data, and how many updates
   were still on their way when the sweep ended.

A CPU profile of the sweep goes to `testdata/memory-profiles/`.

The stand-in Server answers every request after a fixed latency
(`replaceLatency`, `updateLatency`), however many are in flight. Set
`serverMaxConcurrent` to model a Server that works on only so many at once.

`TestSweepLoadProfile_91Targets` is a customer case: 91 targets, 700
application instances, 55 changes a second, and a Server taking 1.1s per
replacement. Its cluster is a seventh the size of the real one (about 100,000
resources rather than 700,000), so time spent reading the whole cluster cache
is understated; time spent waiting on Server is not. Its namespaces hold about
1,000 resources each, which is a guess at the real cluster's.

The size of a namespace matters: the cluster cache reads a whole namespace to
walk any resource's children. With all 100,000 resources in one namespace, the
targets spent the sweep doing that and fell behind on resource changes.

To add a scenario, copy one of the `TestSweepLoadProfile_*` functions and
change the `sweepLoadConfig` values.
