"""API client modules for REST and GraphQL communication.

This module provides unified API client interfaces for both REST and GraphQL
communication patterns.
"""

import asyncio
import json
from typing import Any, Dict, List, Optional, Type, TypeVar, Callable, Coroutine
from enum import Enum
from urllib.parse import urljoin
import aiohttp
from aiohttp import ClientSession, ClientResponse
from urllib3.exceptions import HTTPError

from .logger import setup_logger

T = TypeVar('T')

logger = setup_logger(__name__)


class APIError(Exception):
    """Base exception for API client errors"""
    def __init__(self, message: str, status_code: Optional[int] = None, response: Optional[Dict] = None):
        self.message = message
        self.status_code = status_code
        self.response = response
        super().__init__(message)


class APITimeoutError(APIError):
    """Exception when API request times out"""
    pass


class RateLimitError(APIError):
    """Exception when rate limit is exceeded"""
    pass


class APIMethod(str, Enum):
    """HTTP request methods"""
    GET = "GET"
    POST = "POST"
    PUT = "PUT"
    DELETE = "DELETE"
    PATCH = "PATCH"
    HEAD = "HEAD"
    OPTIONS = "OPTIONS"


class RESTRequestConfig:
    """Configuration for REST API requests"""
    def __init__(
        self,
        url: str,
        method: APIMethod,
        headers: Optional[Dict[str, str]] = None,
        params: Optional[Dict[str, Any]] = None,
        data: Optional[Dict[str, Any]] = None,
        json: Optional[Dict[str, Any]] = None,
        timeout: float = 30.0,
        retry_count: int = 3,
        retry_delay: float = 1.0
    ):
        self.url = url
        self.method = method
        self.headers = headers or {}
        self.params = params or {}
        self.data = data
        self.json = json
        self.timeout = timeout
        self.retry_count = retry_count
        self.retry_delay = retry_delay


class GraphQLRequestConfig:
    """Configuration for GraphQL requests"""
    def __init__(
        self,
        query: str,
        variables: Optional[Dict[str, Any]] = None,
        operation_name: Optional[str] = None,
        timeout: float = 30.0,
        headers: Optional[Dict[str, str]] = None
    ):
        self.query = query
        self.variables = variables or {}
        self.operation_name = operation_name
        self.timeout = timeout
        self.headers = headers or {}


class GraphQLResponse:
    """GraphQL API response"""
    def __init__(self, data: Any, errors: List[Dict] = None):
        self.data = data
        self.errors = errors or []


class RESTClient:
    """REST API client with retry logic and error handling"""

    def __init__(
        self,
        base_url: str,
        default_headers: Optional[Dict[str, str]] = None,
        timeout: float = 30.0,
        max_retries: int = 3,
        retry_delay: float = 1.0
    ):
        """
        Initialize REST client

        Args:
            base_url: Base URL for API
            default_headers: Default headers for requests
            timeout: Default timeout in seconds
            max_retries: Maximum number of retries
            retry_delay: Delay between retries
        """
        self.base_url = base_url.rstrip('/')
        self.default_headers = default_headers or {}
        self.timeout = timeout
        self.max_retries = max_retries
        self.retry_delay = retry_delay
        self._session = None

    async def __aenter__(self):
        await self.start()
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        await self.stop()

    async def start(self):
        """Initialize HTTP session"""
        if self._session is None:
            self._session = ClientSession(
                headers=self.default_headers,
                timeout=aiohttp.ClientTimeout(total=self.timeout)
            )

    async def stop(self):
        """Close HTTP session"""
        if self._session and not self._session.closed:
            await self._session.close()
            self._session = None

    def _should_retry(self, status_code: int, attempt: int) -> bool:
        """Determine if request should be retried"""
        # Retry on server errors (5xx) and network errors
        return status_code >= 500 or status_code == 429

    async def request(
        self,
        config: RESTRequestConfig
    ) -> Dict[str, Any]:
        """
        Make REST API request with retry logic

        Args:
            config: Request configuration

        Returns:
            JSON response dictionary

        Raises:
            APIError: On API errors
            APITimeoutError: On timeout
        """
        url = urljoin(self.base_url, config.url)
        last_error = None

        for attempt in range(config.retry_count + 1):
            try:
                if self._session is None:
                    await self.start()

                async with self._session.request(
                    method=config.method.value,
                    url=url,
                    params=config.params,
                    data=config.data,
                    json=config.json,
                    headers=config.headers
                ) as response:
                    await self._handle_response(response)
                    return await self._parse_response(response)

            except asyncio.TimeoutError:
                last_error = APITimeoutError("Request timeout")
                if attempt < config.retry_count:
                    logger.warning(f"Retry {attempt + 1} for {url}")
                    await asyncio.sleep(self.retry_delay)
                    continue
                raise

            except HTTPError as e:
                last_error = APIError(f"HTTP error: {e}")
                if attempt < config.retry_count:
                    logger.warning(f"Retry {attempt + 1} for {url}")
                    await asyncio.sleep(self.retry_delay)
                    continue
                raise

            except Exception as e:
                last_error = e
                raise APIError(f"Unexpected error: {e}")

        raise last_error  # Fallback

    async def _handle_response(self, response: ClientResponse):
        """Handle HTTP response status codes"""
        status_code = response.status

        # Successful response
        if status_code >= 200 and status_code < 300:
            return

        # Rate limit
        if status_code == 429:
            raise RateLimitError(
                f"Rate limit exceeded: {status_code}",
                status_code=status_code
            )

        # Error parsing
        try:
            error_data = await response.json()
        except Exception:
            error_data = {"message": response.reason}

        raise APIError(
            f"API error (status {status_code}): {error_data.get('message', 'Unknown error')}",
            status_code=status_code,
            response=error_data
        )

    async def _parse_response(self, response: ClientResponse) -> Dict[str, Any]:
        """Parse response JSON"""
        try:
            return await response.json()
        except Exception:
            return {"raw": await response.text()}

    # Convenience methods
    async def get(
        self,
        url: str,
        params: Optional[Dict[str, Any]] = None,
        headers: Optional[Dict[str, str]] = None,
        timeout: Optional[float] = None
    ) -> Dict[str, Any]:
        """GET request"""
        config = RESTRequestConfig(
            url=url,
            method=APIMethod.GET,
            headers=headers,
            params=params,
            timeout=timeout or self.timeout
        )
        return await self.request(config)

    async def post(
        self,
        url: str,
        data: Optional[Dict[str, Any]] = None,
        json: Optional[Dict[str, Any]] = None,
        headers: Optional[Dict[str, str]] = None,
        timeout: Optional[float] = None
    ) -> Dict[str, Any]:
        """POST request"""
        config = RESTRequestConfig(
            url=url,
            method=APIMethod.POST,
            headers=headers,
            data=data,
            json=json,
            timeout=timeout or self.timeout
        )
        return await self.request(config)

    async def put(
        self,
        url: str,
        data: Optional[Dict[str, Any]] = None,
        json: Optional[Dict[str, Any]] = None,
        headers: Optional[Dict[str, str]] = None,
        timeout: Optional[float] = None
    ) -> Dict[str, Any]:
        """PUT request"""
        config = RESTRequestConfig(
            url=url,
            method=APIMethod.PUT,
            headers=headers,
            data=data,
            json=json,
            timeout=timeout or self.timeout
        )
        return await self.request(config)

    async def delete(
        self,
        url: str,
        params: Optional[Dict[str, Any]] = None,
        headers: Optional[Dict[str, str]] = None,
        timeout: Optional[float] = None
    ) -> Dict[str, Any]:
        """DELETE request"""
        config = RESTRequestConfig(
            url=url,
            method=APIMethod.DELETE,
            headers=headers,
            params=params,
            timeout=timeout or self.timeout
        )
        return await self.request(config)


class GraphQLClient:
    """GraphQL API client with request batching and error handling"""

    def __init__(
        self,
        url: str,
        headers: Optional[Dict[str, str]] = None,
        timeout: float = 30.0,
        retries: int = 3
    ):
        """
        Initialize GraphQL client

        Args:
            url: GraphQL endpoint URL
            headers: Default headers for requests
            timeout: Request timeout
            retries: Number of retry attempts
        """
        self.url = url
        self.headers = headers or {}
        self.timeout = timeout
        self.retries = retries
        self._session: Optional[ClientSession] = None

    async def __aenter__(self):
        await self.start()
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        await self.stop()

    async def start(self):
        """Initialize HTTP session"""
        if self._session is None:
            self._session = ClientSession(
                headers=self.headers,
                timeout=aiohttp.ClientTimeout(total=self.timeout)
            )

    async def stop(self):
        """Close HTTP session"""
        if self._session and not self._session.closed:
            await self._session.close()
            self._session = None

    async def execute(
        self,
        query: str,
        variables: Optional[Dict[str, Any]] = None,
        operation_name: Optional[str] = None
    ) -> GraphQLResponse:
        """
        Execute GraphQL query

        Args:
            query: GraphQL query string
            variables: Query variables
            operation_name: Operation name (optional)

        Returns:
            GraphQLResponse with data and errors
        """
        request_data = {
            "query": query,
            "variables": variables or {},
            "operationName": operation_name
        }

        last_error = None

        for attempt in range(self.retries):
            try:
                if self._session is None:
                    await self.start()

                async with self._session.post(
                    self.url,
                    json=request_data
                ) as response:
                    response_data = await self._parse_graphql_response(response)
                    return response_data

            except HTTPError as e:
                last_error = e
                if attempt < self.retries - 1:
                    await asyncio.sleep(1.0)
                    continue
                raise

        raise last_error or APIError("GraphQL request failed")

    async def batch_execute(
        self,
        requests: List[GraphQLRequestConfig]
    ) -> List[GraphQLResponse]:
        """
        Execute multiple GraphQL requests in a batch
        Note: This sends a single HTTP request with multiple queries

        Args:
            requests: List of GraphQL requests

        Returns:
            List of GraphQL responses in same order
        """
        batch_data = []

        for req in requests:
            batch_data.append({
                "query": req.query,
                "variables": req.variables,
                "operationName": req.operation_name
            })

        try:
            if self._session is None:
                await self.start()

            async with self._session.post(
                self.url,
                json={"batchRequests": batch_data}
            ) as response:
                data = await self._parse_graphql_response(response)
                return data

        except HTTPError as e:
            raise APIError(f"Batch GraphQL request failed: {e}")

    async def mutate(
        self,
        mutation: str,
        variables: Optional[Dict[str, Any]] = None,
        operation_name: Optional[str] = None
    ) -> GraphQLResponse:
        """
        Execute GraphQL mutation

        Args:
            mutation: GraphQL mutation string
            variables: Mutation variables
            operation_name: Operation name (optional)

        Returns:
            GraphQLResponse with data and errors
        """
        return await self.execute(mutation, variables, operation_name)

    async def subscribe(
        self,
        subscription: str,
        variables: Optional[Dict[str, Any]] = None,
            callback: Callable[[Dict], Any] = None
    ):
        """
        Execute GraphQL subscription (streaming)

        Args:
            subscription: GraphQL subscription string
            variables: Subscription variables
            callback: Async callback to handle each payload
        """
        request_data = {
            "query": subscription,
            "variables": variables or {},
            "operationName": "Subscription"
        }

        if self._session is None:
            await self.start()

        async with self._session.post(
            self.url,
            json=request_data
        ) as response:
            # GraphQL subscriptions return Server-Sent Events
            async for chunk in response.content:
                payload = chunk.decode().strip()
                if payload.startswith("data: "):
                    try:
                        data = json.loads(payload[6:])
                        await callback(data)
                    except Exception as e:
                        logger.error(f"Error processing subscription: {e}")

    async def _parse_graphql_response(self, response: ClientResponse) -> GraphQLResponse:
        """Parse GraphQL response"""
        response_data = await response.json()

        if errors := response_data.get("errors", []):
            logger.warning(f"GraphQL errors: {errors}")

        return GraphQLResponse(
            data=response_data.get("data"),
            errors=response_data.get("errors")
        )


def create_rest_client(**kwargs) -> RESTClient:
    """Factory function to create REST client"""
    return RESTClient(**kwargs)


def create_graphql_client(**kwargs) -> GraphQLClient:
    """Factory function to create GraphQL client"""
    return GraphQLClient(**kwargs)