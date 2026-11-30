class IGDBApiError(Exception):
    status: int
    query: str
    response: str

    def __init__(self, status: int, query: str, response: str):
        self.status = status
        self.query = query
        self.response = response
        super().__init__(
            f"There was an error using the response from IGDB, code {status}.\nWe sent:\n{query}\nThey sent:\n{response}"
        )
