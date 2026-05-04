# message-queue

In-process and standalone message queue with standard semantics: send, receive, delete, visibility timeout, dead-letter queues, and FIFO ordering. Enables decoupled async communication between sibling projects. Ships as an npm package with an HTTP server mode.

Operator context: Build this in rust and have goals to make this SQS compliant. and it should use the distributed core project and have an admin page built in react to allow for visibility. It should work across multiple nodes and be able to scale horizontally.
