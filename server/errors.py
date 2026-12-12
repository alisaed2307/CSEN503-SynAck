"""The one error type every route raises. Owner: Member 3 (HTTP core).

A RequestError carries an HTTP status. The HTTP layer turns it into a JSON reply
({"error": ...} with that status); the RLP session turns it into a NAK frame.
"""


class RequestError(Exception):
    def __init__(self, message, status=400):
        super().__init__(message)
        self.status = status
