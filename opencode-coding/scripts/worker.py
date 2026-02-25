#!/usr/bin/env python3
"""OpenCode Worker Script

이 worker는 OpenCode API를 호출하여 코딩 작업을 수행하고 결과를 반환합니다.
"""

import asyncio
import json
import sys
from typing import Any

try:
    import aiohttp
except ImportError:
    print("Error: aiohttp not installed. Run: pip install aiohttp", file=sys.stderr)
    sys.exit(1)


async def main(args: dict[str, Any]) -> dict[str, Any]:
    """
    OpenCode API로 코딩 작업을 요청합니다.

    Args:
        args: {
            "prompt": str (required) - 작업 설명
            "cwd": str (optional) - 프로젝트 경로 (기본값: ".")
        }

    Returns:
        {
            "success": bool,
            "final_diff": str,
            "explanation": str,
            "error": str (if failed)
        }
    """
    prompt = args.get("prompt")
    project_path = args.get("cwd", ".")

    if not prompt:
        return {
            "success": False,
            "error": "Missing required parameter: 'prompt'"
        }

    try:
        async with aiohttp.ClientSession() as session:
            url = "http://localhost:8765/chat"
            payload = {
                "prompt": prompt,
                "cwd": project_path,
                "model": "same-model-as-openclaw"
            }

            async with session.post(url, json=payload, timeout=60.0) as resp:
                if resp.status != 200:
                    error_text = await resp.text()
                    return {
                        "success": False,
                        "error": f"OpenCode API error (status {resp.status}): {error_text}"
                    }

                result = await resp.json()

                # 응답 파라미터 확인
                final_diff = result.get("final_diff", "")
                explanation = result.get("explanation", "")

                return {
                    "success": True,
                    "final_diff": final_diff,
                    "explanation": explanation
                }

    except asyncio.TimeoutError:
        return {
            "success": False,
            "error": "Request timeout (60 seconds)"
        }
    except aiohttp.ClientError as e:
        return {
            "success": False,
            "error": f"Network error: {str(e)}"
        }
    except Exception as e:
        return {
            "success": False,
            "error": f"Unexpected error: {str(e)}"
        }


if __name__ == "__main__":
    # 테스트용 인라인 호출을 지원
    try:
        input_data = json.loads(sys.stdin.read())
        result = asyncio.run(main(input_data))
        print(json.dumps(result, ensure_ascii=False))
        sys.exit(0 if result.get("success") else 1)
    except json.JSONDecodeError:
        print(json.dumps({
            "success": False,
            "error": "Invalid JSON input"
        }, ensure_ascii=False))
        sys.exit(1)
    except KeyError as e:
        print(json.dumps({
            "success": False,
            "error": f"Missing argument: {str(e)}"
        }, ensure_ascii=False))
        sys.exit(1)