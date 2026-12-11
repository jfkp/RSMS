# SmartRouter V0

```mermaid
sequenceDiagram
    participant UI as Client UI
    participant SR as SmartRouter
    participant LLM as LLMaaS

    UI->>SR: POST /chat
    SR->>LLM: callInference()
    LLM-->>SR: response
    SR-->>UI: response
```