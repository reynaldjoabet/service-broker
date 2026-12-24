-- The values an operation may have. NOT VALID checks new rows at once without reading the table;
-- V3 checks the rows that are already there, in a transaction of its own.

SET LOCAL lock_timeout = '5s';

ALTER TABLE service_instances
    ADD CONSTRAINT service_instances_operation_kind
        CHECK (operation_kind IN ('provision', 'update', 'deprovision')) NOT VALID,
    ADD CONSTRAINT service_instances_operation_state
        CHECK (operation_state IN ('in progress', 'succeeded', 'failed')) NOT VALID,
    ADD CONSTRAINT service_instances_operation_complete
        CHECK (num_nonnulls(operation_id, operation_kind, operation_state, operation_complete_at) IN (0, 4)) NOT VALID;

ALTER TABLE service_bindings
    ADD CONSTRAINT service_bindings_operation_kind
        CHECK (operation_kind IN ('bind', 'unbind')) NOT VALID,
    ADD CONSTRAINT service_bindings_operation_state
        CHECK (operation_state IN ('in progress', 'succeeded', 'failed')) NOT VALID,
    ADD CONSTRAINT service_bindings_operation_complete
        CHECK (num_nonnulls(operation_id, operation_kind, operation_state, operation_complete_at) IN (0, 4)) NOT VALID;
