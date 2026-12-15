# Resource health checks

The Kubernetes monitor works out the health of built-in Kubernetes resources such as Deployments and Pods. It has no way to know the health of most custom resources, so they report no health of their own.

A resource health check tells the monitor how to work out the health of one kind of resource, using a Lua script. Checks are defined once for the whole cluster and apply to every resource of that kind that the monitor reports on. The scripts take the same form as [Argo CD custom health checks](https://argo-cd.readthedocs.io/en/stable/operator-manual/health/#custom-health-checks).

Resource health checks are an optional add-on. They are not part of the Helm chart. The monitor detects the add-on and uses it without any configuration or restart.

## Installing

Install the custom resource definition from a checkout of this repository:

```sh
kubectl apply -f addons/resource-health-checks/crd.yaml
```

Or straight from GitHub:

```sh
kubectl apply -f https://raw.githubusercontent.com/OctopusDeploy/kubernetes-monitor/main/addons/resource-health-checks/crd.yaml
```

Then apply one `ResourceHealthCheck` for each kind of resource you want to check.

## Defining a check

`ResourceHealthCheck` is cluster-scoped, with `apiVersion: monitor.octopus.com/v1alpha1`.

| Field          | Required | Description                                                                                                     |
|----------------|----------|-----------------------------------------------------------------------------------------------------------------|
| `spec.group`   | No       | API group of the resources to check, for example `cert-manager.io`. Defaults to `""`, the core group.            |
| `spec.kind`    | Yes      | Kind of the resources to check, for example `Certificate`.                                                      |
| `spec.version` | No       | API version of the resources to check, for example `v1`. When omitted, the check applies to every version.      |
| `spec.lua`     | Yes      | The Lua health script.                                                                                          |

This example reports the health of cert-manager Certificates from their `Ready` condition. It is also in [addons/resource-health-checks/examples](../addons/resource-health-checks/examples/cert-manager-certificate.yaml).

```yaml
apiVersion: monitor.octopus.com/v1alpha1
kind: ResourceHealthCheck
metadata:
  name: cert-manager-certificate
spec:
  group: cert-manager.io
  kind: Certificate
  lua: |
    local health = {status = "Progressing", message = "Waiting for the certificate to be issued"}
    if obj.status ~= nil and obj.status.conditions ~= nil then
      for _, condition in ipairs(obj.status.conditions) do
        if condition.type == "Ready" then
          if condition.status == "True" then
            health.status = "Healthy"
          elseif condition.status == "False" then
            health.status = "Degraded"
          end
          health.message = condition.message
        end
      end
    end
    return health
```

List the installed checks with `kubectl get resourcehealthchecks`.

## Writing the Lua script

- The live resource is available as the global `obj`, for example `obj.status.conditions`.
- The script returns a table with a `status` and an optional `message`.
- `status` is one of `Healthy`, `Progressing`, `Degraded`, `Suspended`, `Missing` or `Unknown`.
- A script that fails, or returns any other status, makes the resource `Unknown`, with the error as the message.
- A script that returns `nil` leaves the resource to the monitor's own health checks.
- Fields can be missing, especially `obj.status` on a new resource. Check for `nil` before reading nested fields.

Limits:

- The Lua standard libraries are not available, apart from the base functions (`ipairs`, `pairs`, `tostring` and so on), `table`, and the time functions of `os`. There is no `string`, `math` or `io`.
- A script is stopped after 1 second.

Scripts written for Argo CD's `resource.customizations.health.<group>_<kind>` setting work unchanged, unless they rely on `useOpenLibs`.

## Which check applies

- A check applies to resources with the same group and kind.
- A check that sets `version` only applies to that version, and takes precedence over a check for the same group and kind that doesn't set one.
- If several checks are equally specific for the same resources, the one whose `metadata.name` sorts first is used. The monitor logs a warning naming the others.
- A check replaces any health check the monitor already has for that kind, including for built-in resources such as Deployments.
- A resource that is being deleted is always `Progressing`, whatever the check says.

## When changes take effect

The monitor re-reads the checks every minute. A resource's health is then updated the next time the resource changes, or the next time the monitor refreshes its resources, whichever comes first.

Deleting a `ResourceHealthCheck` removes that check. Deleting the custom resource definition removes all of them.

## Permissions

The monitor's service account needs `get` and `list` on `resourcehealthchecks.monitor.octopus.com`. Without them the monitor behaves as if there were no checks.

The Helm chart's default `monitor.rules` grant read access to every resource, so a default cluster-wide install needs nothing more.

Extra access is needed when:

- `monitor.rules` has been customised and no longer covers `resourcehealthchecks` in `monitor.octopus.com`, or
- the monitor is namespace-scoped: `global.targetNamespaces` is set and `monitor.clusterScopedResources` is not. The chart then only creates Roles in the target namespaces, which can't grant access to a cluster-scoped resource.

In those cases, grant the access with a ClusterRole and ClusterRoleBinding:

```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: kubernetes-monitor-resource-health-checks
rules:
  - apiGroups:
      - monitor.octopus.com
    resources:
      - resourcehealthchecks
    verbs:
      - get
      - list
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata:
  name: kubernetes-monitor-resource-health-checks
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: ClusterRole
  name: kubernetes-monitor-resource-health-checks
subjects:
  - kind: ServiceAccount
    name: <monitor service account>
    namespace: <monitor namespace>
```

The service account is in the namespace the monitor is installed in. Its name is `serviceAccount.name` if that value is set. Otherwise it is the Helm release name when the release name contains `kubernetes-monitor`, and `<release name>-kubernetes-monitor` when it doesn't (or `fullnameOverride`, if set). To check, run `kubectl get serviceaccounts -n <monitor namespace>`.

The monitor picks up the new access within a minute.
