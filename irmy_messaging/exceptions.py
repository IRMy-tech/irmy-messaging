class RabbitException(Exception):
    def __init__(self, message: str):
        self.message = message
        super().__init__(message)


class UnroutableMessageError(RabbitException):
    """``publish(..., require_route=True)``: the broker returned the message because no
    queue is bound for its routing key (for example, the consumer has not started yet
    and has not declared its queue). Nothing was delivered; publish again later."""
