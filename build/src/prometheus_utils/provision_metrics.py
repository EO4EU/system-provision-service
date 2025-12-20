from prometheus_client import Counter, Gauge, start_http_server


class ProvisionSvcProm:
    """Keep metrics at 10 Maximum"""

    _errors_total = Counter("provision_errors_total", "Total number of errors occurred")
    _success_total = Counter(
        "provision_success_total", "Total number of successful operations occurred"
    )
    _inc_messages_total = Counter(
        "provision_incoming_total", "Total number of requests received"
    )
    _out_messages_total = Counter(
        "provision_outgoing_total", "Total number of messages dispatched"
    )
    _active_workflows = Gauge(
        "provision_active_workflows", "Current number of active workflows"
    )
    _workflow_gauge_value = 0

    @classmethod
    def start_http_server(cls):
        start_http_server(8000)

    @classmethod
    def provision_errors(cls):
        cls._errors_total.inc()

    @classmethod
    def provision_successful_op(cls):
        cls._success_total.inc()

    @classmethod
    def update_workflow_gauge(cls):
        cls._workflow_gauge_value += 1
        cls._active_workflows.set(cls._workflow_gauge_value)

    @classmethod
    def incoming_messages_counter(cls):
        cls._inc_messages_total.inc()

    @classmethod
    def outgoing_messages_counter(cls):
        cls._out_messages_total.inc()
