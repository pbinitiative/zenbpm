---
sidebar_position: 110
description: "ZenBPM's official Go and Java client libraries: deploy processes, start instances and run job workers over REST and gRPC, with a Spring Boot starter for Java."
---
# Client Libraries

ZenBPM provides officially supported client libraries in multiple programming languages to help developers integrate with the engine more easily.

The versions of the libraries are aligned with the ZenBPM engine versions.

## Migrating resource uploads to ZenBPM 1.8

BPMN and DMN deployment requests now send the file contents directly as the request body
with `Content-Type: application/octet-stream`. The endpoint paths remain
`POST /v1/process-definitions` and `POST /v1/dmn-resource-definitions`.

Update BPMN clients that send a multipart `resource` field and DMN clients that send
`application/xml`; these previous content types now receive `415 Unsupported Media Type`.
For curl, replace `-F "resource=@process.bpmn"` with
`-H "Content-Type: application/octet-stream" --data-binary @process.bpmn`.
In Go, use the `CreateProcessDefinitionWithBodyWithResponse` or
`CreateDmnResourceDefinitionWithBodyWithResponse` method shown below. The generated
`CreateProcessDefinitionMultipartBody` and `CreateProcessDefinitionMultipartRequestBody`
types have been removed.

## Go Client

The Go client is part of the ZenBPM engine and is available as package `github.com/pbinitiative/zenbpm/pkg/zenclient`.

The `zenclient` package provides two clients:
- REST (HTTP) client for managing process/decision resources, starting instances, etc.
- gRPC worker client for subscribing to job types and completing/failing jobs via a bidirectional stream.

### Usage examples
#### Deploy a BPMN process definition and start a process instance
Simplified example:
```go
restClient, err := zenclient.NewClientWithResponses("http://localhost:8080/v1")
if err != nil {
    panic(err)
}

resp1, err := restClient.CreateProcessDefinitionWithBodyWithResponse(
    ctx,
    "application/octet-stream",
    bytes.NewReader(bpmnBytes),
)
if err != nil {
    panic(err)
}
var processDefinitionKey int64
switch {
case resp1.JSON201 != nil:
    processDefinitionKey = resp1.JSON201.ProcessDefinitionKey
case resp1.JSON200 != nil:
    processDefinitionKey = resp1.JSON200.ProcessDefinitionKey
default:
    panic("process deployment failed")
}

startBody := zenclient.CreateProcessInstanceJSONRequestBody{
    ProcessDefinitionKey: processDefinitionKey,
}
startResp, err := restClient.CreateProcessInstanceWithResponse(ctx, startBody)
if err != nil {
    panic(err)
}
if startResp.JSON201 == nil {
    panic("process start failed")
}
```

A BPMN deployment is idempotent against the latest definition with the same BPMN process ID.
It returns `200 OK` and that existing key when the XML content is identical after formatting normalization;
a new process ID or a content change creates a new version and returns `201 Created`.

#### Deploy a DMN resource definition

Simplified example:
```go
restClient, err := zenclient.NewClientWithResponses("http://localhost:8080/v1")
if err != nil {
    panic(err)
}

resp, err := restClient.CreateDmnResourceDefinitionWithBodyWithResponse(
    ctx,
    "application/octet-stream",
    bytes.NewReader(dmnBytes),
)
if err != nil {
    panic(err)
}
if resp.JSON201 == nil && resp.JSON200 == nil {
    panic("DMN deployment failed")
}
```

A DMN deployment follows the same rule using the DMN resource definition ID: `200 OK` returns the
latest existing key for identical normalized XML, while a new ID or content change creates a new version
and returns `201 Created`.

#### Register a worker
Simplified example:
```go
conn, _ := grpc.NewClient("127.0.0.1:9090", grpc.WithTransportCredentials(insecure.NewCredentials()))
defer conn.Close()

zen := zenclient.NewGrpc(conn)

jobWorker := func(ctx context.Context, job *proto.WaitingJob) (map[string]any, *zenclient.WorkerError) {
// ...
}

zen.RegisterWorker(context.Background(), "my-client-id", jobWorker, "my-job-type")
```

`RegisterWorker` subscribes with the engine's default lock duration and active-job cap. To ask for
other values per job type, use `RegisterWorkerWithOptions`:
```go
worker, err := zen.RegisterWorkerWithOptions(context.Background(), "my-client-id", jobWorker,
	zenclient.WithJobType("my-job-type", zenclient.WithLockDuration(5*time.Minute), zenclient.WithMaxActiveJobs(20)))
```
The engine caps both values at its configured maximum and reports the effective deadline in
`job.GetLockUntil()`. The worker does not renew locks by itself: a handler which needs longer than
its lock calls `worker.ExtendDeliveryLock(ctx, job, 0)` before the deadline, with a `ctx` that
carries a deadline. It extends the lock of the handler's own delivery only, and answers
`zenclient.ErrLockNotHeld` once the job was handed out again, even to this worker;
`worker.ExtendLock(ctx, job.GetKey(), 0)` extends whatever lock the worker holds on the job. An error which `errors.Is` `zenclient.ErrLeaderUnavailable` means the partition
leader could not be reached or has just changed: retry the call in a moment instead of failing the
job, and count on the deadline of the last confirmed answer only, the outcome of the failed call is
unknown. See [Jobs](../reference/jobs.md) for the lock semantics.

A handler which cannot finish a job returns a `*zenclient.WorkerError`. With an `ErrorCode` it
throws a BPMN error. Without one it spends one of the job's retries: the engine hands the job out
again after its backoff and creates an incident only when no retries are left. `Retries` and
`RetryBackoff` override what remains and how long the job waits; left `nil`, the engine decrements
and applies the task definition's `retryBackoff`. `job.GetAttempt()` and `job.GetRetries()` tell the
handler which attempt it runs and how many are left:
```go
return nil, &zenclient.WorkerError{Err: err, RetryBackoff: new(30 * time.Second)}
```
The failure names the delivery token of its delivery, `job.GetDeliveryToken()`, so it counts once
however often it reaches the engine, and not at all once the job was handed out again, as after the
lock of the delivery lapsed while the handler still worked: the newer delivery decides. See
[Delivery tokens](../reference/jobs.md#delivery-tokens).
## Java Client

The Java client is available on GitHub at [pbinitiative/zenbpm-java-client](https://github.com/pbinitiative/zenbpm-java-client). Its Maven group and Java package prefix are `org.pbinitiative.zenbpm`.

### Compatibility

The ZenBPM Java client has been tested on:

- Java 17 and Spring Boot 3
- Java 8 and Spring Boot 2.7

The examples below target Java 17 and Spring Boot 3 and intentionally use modern Java syntax.

### Dependencies

For a minimal Spring Boot application, use the standard Boot starter together with the ZenBPM starter and a gRPC channel provider:

```xml
<parent>
  <groupId>org.springframework.boot</groupId>
  <artifactId>spring-boot-starter-parent</artifactId>
  <version>3.5.16</version>
  <relativePath/>
</parent>

<properties>
  <java.version>17</java.version>
</properties>

<dependencies>
  <dependency>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-starter</artifactId>
  </dependency>
  <dependency>
    <groupId>org.pbinitiative.zenbpm</groupId>
    <artifactId>zenbpm-spring-boot-starter</artifactId>
    <version>1.5.0</version>
  </dependency>
  <dependency>
    <groupId>io.grpc</groupId>
    <artifactId>grpc-netty-shaded</artifactId>
    <version>1.78.0</version>
  </dependency>
</dependencies>
```

Do **not** directly declare `org.pbinitiative.zenbpm:zenbpm-client-core` in a Spring application: `zenbpm-spring-boot-starter` brings `zenbpm-client-core` transitively. Client 1.5.0 supplies the gRPC APIs and stubs but no `ManagedChannel` provider, so `grpc-netty-shaded` is required when using `@JobWorker`; it is not an optional worker transport.

A non-Spring application may instead declare `org.pbinitiative.zenbpm:zenbpm-client-core:1.5.0` to use the generated REST APIs or gRPC stubs, but it must construct and configure the clients itself. gRPC use still requires a channel provider. `@JobWorker` and its auto-configuration are provided by the Spring Boot starter.

### Configuration

This tested `application.yml` uses kebab-case Spring properties and environment overrides for the engine endpoints:

```yaml
zenbpm:
  rest-url: ${ZENBPM_REST_URL:http://localhost:8080/v1}
  rest-logging-enabled: false
  grpc-host: ${ZENBPM_GRPC_HOST:localhost}
  grpc-port: ${ZENBPM_GRPC_PORT:9090}
  # Local development only. Use gRPC TLS and an HTTPS REST URL in other environments.
  grpc-plaintext: true
  grpc-logging-enabled: false
  job-worker-enabled: true

otel:
  sdk:
    disabled: true
```

Keep client logging disabled by default, especially when process variables may contain sensitive data. If REST logging is enabled, OkHttp `BASIC` logging at DEBUG emits request/response lines, not headers or bodies; TRACE can expose full HTTP data. gRPC TRACE logging can expose job variables and results.

### REST: deploy and start

Place the example classes in the same package as, or a child package of, your `@SpringBootApplication` class so Spring discovers them. Replace the example `package` declaration with your application's package when needed.

`ZenbpmClientService` supplies the configured `ApiClient`. Deploy a `java.io.File` with `ProcessDefinitionApi`, then start with a business key and variables in `CreateProcessInstanceRequest`:

```java
package com.example.zenbpmverification;

import java.io.File;
import java.util.Map;

import org.pbinitiative.zenbpm.client.ApiClient;
import org.pbinitiative.zenbpm.client.ApiException;
import org.pbinitiative.zenbpm.client.api.ProcessDefinitionApi;
import org.pbinitiative.zenbpm.client.api.ProcessInstanceApi;
import org.pbinitiative.zenbpm.client.api.dto.CreateProcessInstanceRequest;
import org.pbinitiative.zenbpm.client.api.dto.ProcessInstance;
import org.pbinitiative.zenbpm.rest.ZenbpmClientService;
import org.springframework.stereotype.Service;

@Service
public class ZenbpmRestService {

    private final ApiClient apiClient;
    private final ProcessDefinitionApi processDefinitionApi;
    private final ProcessInstanceApi processInstanceApi;

    public ZenbpmRestService(ZenbpmClientService zenbpmClientService) {
        this.apiClient = zenbpmClientService.getApiClient();
        this.processDefinitionApi = new ProcessDefinitionApi(apiClient);
        this.processInstanceApi = new ProcessInstanceApi(apiClient);
    }

    public long deploy(File bpmnFile) throws ApiException {
        return processDefinitionApi.createProcessDefinition(bpmnFile).getProcessDefinitionKey();
    }

    public ProcessInstance start(
            long processDefinitionKey,
            String businessKey,
            Map<String, Object> variables) throws ApiException {
        CreateProcessInstanceRequest request = new CreateProcessInstanceRequest()
                .processDefinitionKey(processDefinitionKey)
                .businessKey(businessKey)
                .variables(variables);

        return processInstanceApi.createProcessInstance(request);
    }

    public ProcessInstance get(long processInstanceKey) throws ApiException {
        return processInstanceApi.getProcessInstance(processInstanceKey);
    }
}
```

### gRPC worker

The worker must be a discovered Spring bean. This example validates that `email` is a nonblank `String` and returns a mock completion:

```java
package com.example.zenbpmverification;

import java.util.Map;

import org.pbinitiative.zenbpm.grpc.JobContext;
import org.pbinitiative.zenbpm.grpc.JobWorker;
import org.springframework.stereotype.Component;

@Component
public class EmailWorker {

    /** Returns a mock confirmation; this worker does not send an actual email. */
    @JobWorker("send-email")
    public Map<String, Object> sendEmail(JobContext context) {
        Object emailValue = context.getVariables().get("email");
        if (!(emailValue instanceof String email) || email.isBlank()) {
            throw new IllegalArgumentException("Job variable 'email' must be a nonblank String");
        }

        return Map.of(
                "emailSent", true,
                "confirmation", "Mock email confirmation for " + email);
    }
}
```

An exception from the method fails the job. The returned map is serialized as job-completion output variables. The worker manager connects only when `zenbpm.job-worker-enabled` is true **and** at least one annotated worker has been discovered.

### Tested flow

The BPMN service task's job type must match the annotation. Declare `xmlns:zenbpm="http://zenbpm.pbinitiative.org/1.0"` on the BPMN definitions and place the task definition and output mappings inside the service task's extension elements:

```xml
<bpmn:serviceTask id="SendEmailTask" name="Send email">
  <bpmn:extensionElements>
    <zenbpm:taskDefinition type="send-email" retries="3"/>
    <zenbpm:ioMapping>
      <zenbpm:output source="=emailSent" target="emailSent"/>
      <zenbpm:output source="=confirmation" target="confirmation"/>
    </zenbpm:ioMapping>
  </bpmn:extensionElements>
</bpmn:serviceTask>
```

Deploy the BPMN `File` and start the instance through `ZenbpmRestService`, passing `Map.of("email", "customer@example.com")` and a business key. The `EmailWorker` then receives and completes the `send-email` job over gRPC; the mappings copy its `emailSent` and `confirmation` outputs into process variables.

## Future Clients

- Python
- JavaScript / TypeScript
