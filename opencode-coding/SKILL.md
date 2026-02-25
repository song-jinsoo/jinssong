---
name: opencode-coding
description: OpenCode API로 코딩 작업을 수행합니다. 사용자가 OpenCode와 통합하여 코드 생성 및 수정 작업을 할 때 이 스킬이 트리거됩니다. 코딩 작업 키워드가 포함된 요청이 발생하면 자동으로 활성화됩니다.
---

# Opencode Coding Skill

이 skill은 OpenCode API를 통해 코딩 작업을 수행하고 결과를 반환합니다.

## How to Use

OpenCode API에 코딩 작업 요청을 하려면:

1. **Worker 실행**: `scripts/worker.py`를 사용하여 worker를 실행합니다.
   - 파라미터: `{"prompt": "작업 설명", "cwd": "프로젝트 경로(선택)"}`
   - 예시: `{"prompt": "이 파일에 로그인 기능을 추가해", "cwd": "./my-project"}`

2. **결과 해석**:
   - `final_diff`: 생성/수정된 코드의 변경 사항
   - `explanation`: 개발자에게 제공되는 설명

## Worker Location

- **scripts/worker.py**

## Example Usage

```
Execute worker: scripts/worker.py with args:
{
  "prompt": "Create a function to fetch user data from API",
  "cwd": "./my-project"
}

Expected output:
{
  "success": true,
  "final_diff": "+ def fetch_user_data(url):\n+     return requests.get(url).json()",
  "explanation": "Function created to fetch user data from API endpoint."
}
```

## Error Handling

Worker는 다음 오류 상황에서 실패를 반환합니다:
- 미존재 파라미터 (필수 파라미터 누락)
- OpenCode API 오류 (상태 코드 응답)
- 네트워크 시간 초과
- 예상치 못한 예외

## Dependencies

- aiohttp