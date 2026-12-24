-- Reads the existing rows without blocking reads or writes.

SET LOCAL lock_timeout = '5s';

ALTER TABLE service_instances
    VALIDATE CONSTRAINT service_instances_operation_kind,
    VALIDATE CONSTRAINT service_instances_operation_state,
    VALIDATE CONSTRAINT service_instances_operation_complete;

ALTER TABLE service_bindings
    VALIDATE CONSTRAINT service_bindings_operation_kind,
    VALIDATE CONSTRAINT service_bindings_operation_state,
    VALIDATE CONSTRAINT service_bindings_operation_complete;
