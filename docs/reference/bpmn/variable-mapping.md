---
sidebar_position: 2
sidebar_label: Variable mapping
---

# Variables

ZenBPM stores process data as variables. BPMN elements can read variables from their current scope, create local variables while they execute, and propagate selected values back to the parent or catching scope.

## Input mappings

Input mappings create the local variables of an element when a token enters it. Each mapping evaluates its `source` and stores the result under the name given in `target`:

```xml
<zenbpm:ioMapping>
  <zenbpm:input source="=order.totalAmount" target="amount" />
  <zenbpm:input source="EUR" target="currency" />
</zenbpm:ioMapping>
```

- A `source` that starts with `=` is a FEEL expression. Any other `source` is taken as text, as it stands: `EUR` above sets `currency` to the text `EUR`.
- An expression reads the variables of the process instance. It can't read the target of another input mapping of the same element.
- The results stay local to the element. They don't change the variables of the process instance; data leaves an element only through [output mappings](#output-mappings).

What an element does with its local variables depends on its type:

| Element type | Use of the mapped variables |
| --- | --- |
| Tasks that create a job, such as Service Tasks and User Tasks | They are added to the variables of the job. The job receives a copy of the variables of the process instance together with the mapped ones, so a worker reads both. A mapped variable replaces an instance variable of the same name in the job. |
| Business Rule Tasks that call a decision | They are the input of the decision. |
| Call Activities | The called instance starts with a copy of the parent's variables plus the mapped values. See [Call activity](supported-elements/activities/call-activity.md). |

When the input mappings of a task don't evaluate, for example because an expression reads a variable that isn't there, the engine raises an incident on the element. Resolving the incident evaluates the mappings again with the variables as they are then, and the engine refuses the resolution while they still don't evaluate.

## Output mappings

Output mappings control which variables are written from an element's local scope back to the parent process scope. ZenBPM uses different default propagation rules for activities and catching events.

| Element type                                                                                           | With output mappings                             | Without output mappings                                                                                                                 |
| ------------------------------------------------------------------------------------------------------ | ------------------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------- |
| Activities, such as Service Tasks, User Tasks, Business Rule Tasks, Sub Processes, and Call Activities | Only explicitly mapped variables are propagated. | No output variables are propagated. Output variables returned by a job or produced by the activity are not written to the parent scope. |
| Catching events that receive a payload, such as Message Catch Events and Error Boundary Events         | Only explicitly mapped variables are propagated. | All payload variables are propagated to the catching scope as-is.                                                                       |

An output mapping evaluates its source expression against the element's local variable context plus the payload variables. The evaluated result is written to the mapping target in the parent or catching scope.

For activities, define an output mapping whenever data should leave the activity:

```xml
<zenbpm:ioMapping>
  <zenbpm:output source="=result" target="processResult" />
</zenbpm:ioMapping>
```

For catching events, omit output mappings when the complete message or error payload should be copied into the catching scope. Add output mappings when only selected payload variables should be exposed.

## Where output variables are stored

When a job completes the full output variables returned by the job worker are stored on the `Job` record in the `outputVariables` field. These are available via the `/jobs` and `/process-instances/{key}/jobs` endpoints.

When an output mapping is defined on the activity, only the explicitly mapped variables are propagated to the parent process scope. The mapped output variables are stored as historical data on the `FlowElementInstance` record, visible via the `/process-instances/{key}/history` endpoint.

When no output mapping variable is defined, _no variables_ are propagated to the parent process scope and `FlowElementInstance` have no output variables.
