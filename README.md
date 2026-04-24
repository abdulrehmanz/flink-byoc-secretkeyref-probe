# secret-ref-test

Minimal Flink DataStream probe that verifies the Apache Flink native configuration key [`kubernetes.env.secretKeyRef`](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/deployment/config/#kubernetes-env-secretkeyref) is honored by a Kubernetes-based Flink platform, end to end.

Originally built to validate that Ververica BYOC (which runs Flink in native Kubernetes Application Mode under the hood) respects this config key without requiring pod templates, admission webhooks, or any other workaround. The probe works on any Kubernetes-based Flink deployment that supports Flink native Kubernetes Application Mode, not just Ververica BYOC.

## What this probe does

1. In `main()` (runs on the JobManager pod), reads a fixed set of env var names and logs a masked summary.
2. Builds a tiny streaming graph with a 1-record-per-second source and a `RichMapFunction`. In the map function's `open()` (runs on a TaskManager pod), reads the same env vars and logs the same masked summary.
3. Emits one record per second through a print sink so the TM stays alive for inspection.
4. Never prints full secret values. Only length, head (first 3 chars), tail (last 3 chars), and a deterministic hashcode fingerprint. The fingerprint lets you cross-check that JM and TM observed the same value.

## Build

Requires JDK 11 and Maven.

```
mvn clean package
```

The shaded JAR lands at:

```
target/secret-ref-test-0.1.0.jar
```

Quick sanity check:

```
jar tf target/secret-ref-test-0.1.0.jar | grep SecretRefTestJob
```

Expect `com/whatnot/flinkpoc/SecretRefTestJob.class`.

## Flink version compatibility

The pom pins Flink 1.20 for `provided` dependencies. The source uses only pre-1.19 APIs (`open(Configuration)`, `SourceFunction`), so the same JAR also runs on Flink 1.17 and 1.18 without recompiling. No connector dependencies are declared, so there is no connector-version risk.

## How to run on Ververica BYOC

1. Upload the JAR to the Ververica artifact bucket.
2. Create a new JAR deployment in the target workspace. **Do not start it yet.**
3. Entry Point Class: `com.whatnot.flinkpoc.SecretRefTestJob`.
4. Entry Point Main Arguments: leave empty for the default env list, or set `--envs NAME1,NAME2,NAME3` to override.
5. Before starting the deployment, open it and go to the **Configuration** tab. Scroll to the **Parameters** section, click **Edit** on Parameters. In the **Other Configuration** text box (below the typed Parameters fields), paste this single line:

   ```
   kubernetes.env.secretKeyRef: env:KAFKA_SASL_USERNAME,secret:flink-secret-probe,key:kafka-username;env:KAFKA_SASL_PASSWORD,secret:flink-secret-probe,key:kafka-password;env:SR_API_KEY,secret:flink-secret-probe,key:sr-api-key
   ```

   Save the Parameters edit.

6. Create the backing Kubernetes Secret in the workspace namespace (the Ververica workspace namespace, not the `ververica` control plane namespace). Manifest in `k8s/flink-secret-probe.yaml`:

   ```
   kubectl -n <workspace-namespace> apply -f k8s/flink-secret-probe.yaml
   ```

   Or imperatively:

   ```
   kubectl -n <workspace-namespace> create secret generic flink-secret-probe \
     --from-literal=kafka-username=probe-user \
     --from-literal=kafka-password=probe-pass-1234567890 \
     --from-literal=sr-api-key=probe-sr-key-abc
   ```

7. With the Secret in place and the Parameters edit saved, transition the deployment to `RUNNING`.

## How to run on open-source Apache Flink in Application Mode

1. Apply the Kubernetes Secret in the same namespace where you plan to run Flink:
   `kubectl -n <namespace> apply -f k8s/flink-secret-probe.yaml`
2. Submit the Flink Application with the native Kubernetes deployment command, adding the config key:

   ```
   ./bin/flink run-application \
     --target kubernetes-application \
     -Dkubernetes.namespace=<namespace> \
     -Dkubernetes.cluster-id=secret-ref-test \
     -Dkubernetes.container.image=<your flink image with this jar baked into /opt/flink/usrlib> \
     -Dkubernetes.env.secretKeyRef="env:KAFKA_SASL_USERNAME,secret:flink-secret-probe,key:kafka-username;env:KAFKA_SASL_PASSWORD,secret:flink-secret-probe,key:kafka-password;env:SR_API_KEY,secret:flink-secret-probe,key:sr-api-key" \
     local:///opt/flink/usrlib/secret-ref-test-0.1.0.jar
   ```

## What a passing run looks like

JM log:

```
[SecretRefTestJob] ENV CHECK (JM main): KAFKA_SASL_USERNAME len=10 head=pro tail=ser fp=<number> | KAFKA_SASL_PASSWORD len=20 head=pro tail=890 fp=<number> | SR_API_KEY len=18 head=pro tail=abc fp=<number>
```

TM log:

```
[SecretRefTestJob] ENV CHECK (TM open): KAFKA_SASL_USERNAME len=10 head=pro tail=ser fp=<same number> | KAFKA_SASL_PASSWORD len=20 head=pro tail=890 fp=<same number> | SR_API_KEY len=18 head=pro tail=abc fp=<same number>
```

The `fp=` fingerprint must match between JM and TM to prove both pods got the same value.

Pod YAML shows:

```
- name: KAFKA_SASL_USERNAME
  valueFrom:
    secretKeyRef:
      name: flink-secret-probe
      key: kafka-username
- name: KAFKA_SASL_PASSWORD
  valueFrom:
    secretKeyRef:
      name: flink-secret-probe
      key: kafka-password
- name: SR_API_KEY
  valueFrom:
    secretKeyRef:
      name: flink-secret-probe
      key: sr-api-key
```

On both the JobManager pod and the TaskManager pod.

## What a failing run looks like

- Pod stuck in `CreateContainerConfigError`: the Secret does not exist in the workspace namespace, or a `key:` in the config does not exist inside the Secret. `kubectl describe pod` shows the exact reason.
- Pod starts, but log shows `KAFKA_SASL_USERNAME MISSING`: the `kubernetes.env.secretKeyRef` line was silently dropped by the platform somewhere between the Other Configuration text box and `flink-conf.yaml`. That indicates a platform-level bug in whatever is submitting your Flink job.
- Pod starts, JM log shows correct values, TM log shows `MISSING`: unusual. It means Flink injected env on the JM pod but not the TM pod. Inspect the TM pod YAML with `kubectl get pod <tm> -o yaml` and compare to the JM pod YAML.

## Clean up

```
kubectl -n <workspace-namespace> delete secret flink-secret-probe
```

Then stop and delete the Flink deployment through whichever UI or CLI you used.

## Why this works on Ververica BYOC

Short version: Ververica BYOC submits deployments in Flink's **native Kubernetes Application Mode** (`FLINK_DEPLOYMENT_TARGET = "kubernetes-application"`). Pod construction goes through Flink's own `KubernetesClusterDescriptor` and its decorator chain, which includes `EnvSecretsDecorator`. That decorator reads the `kubernetes.env.secretKeyRef` Flink config and appends `valueFrom.secretKeyRef` entries to the JobManager and TaskManager main containers at submission time. The kubelet resolves the Kubernetes Secret at pod start. The resolved value never lands in `flink-conf.yaml`, never in a ConfigMap, never on the Flink UI Configuration tab. Only the reference appears.

The VVP engine code path only strips one key (`env.java.opts`) from the user-provided `flinkConfiguration` map before it reaches Flink. Every other key, including all `kubernetes.*` keys, flows through unchanged.

## Security notes

- `secretKeyRef` resolves at **pod start time**. Rotating the underlying Kubernetes Secret requires a Flink deployment restart to pick up the new value. Rotate-without-restart is a custom Kafka `AuthenticateCallbackHandler`, out of scope for this probe.
- The `kubernetes.env.secretKeyRef` value (env var name, secret name, data key name) IS visible on the platform's Console and on the Flink UI Configuration tab. Only the reference is visible; the resolved secret value is not. Same exposure as any infrastructure-as-code manifest referencing a Secret by name.
- No IRSA / ServiceAccount overrides are required on the Flink pod for this mechanism to work.

## License

Apache License 2.0. See `LICENSE`.
