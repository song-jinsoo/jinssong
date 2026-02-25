# AIOS - Enterprise Automation Operating System
# 팔란티어(Palantir) 스타일 전사 업무 자동화 프레임워크

## 프로젝트 개요

AIOS는 대기업 규모의 데이터 처리, 워크플로우 자동화, 그리고 통합 운영을 위한 엔터프라이즈급 자동화 프레임워크입니다. 팔란티어의 시스템 설계 철학을 기반으로 하여, 복잡한 비즈니스 프로세스를 효율적으로 관리하고 최적화합니다.

## 핵심 기능

### 1. 에플리케이션 구조
- **범용 서비스 아키텍처**: 재사용 가능한 서비스 기반 설계
- **이벤트 기반 통신**: 내부 메시지 전달 시스템
- **리소스 관리**: 시스템 리소스의 효율적인 할당
- **워크플로우 오케스트레이션**: 복잡한 워크플로우의 중앙 제어

### 2. 핵심 컴포넌트

#### SystemConfig
시스템 전체 설정을 관리합니다. 이름, 버전, 환경, 디버그 모드 등을 포함합니다.

#### EventBus
내부 컴포넌트 간 통신을 위한 이벤트 버스입니다. 메시지 발행/구독을 지원합니다.

#### ResourceManager
시스템 리소스를 등록, 조회, 해제합니다.

#### ProcessOrchestrator
복잡한 워크플로우를 중앙에서 제어하며 실행합니다.

#### ErrorHandler
중앙 집중식 에러 처리를 수행합니다.

### 3. 비즈니스 서비스

#### DataProcessingService
데이터 프로세싱 및 변환을 담당합니다. 각종 데이터 변환 파이프라인을 구축할 수 있습니다.

#### AlertService
알림 및 노티케이션 서비스입니다. 시스템 상태, 이벤트에 따라 경고를 발송합니다.

#### ReportingService
보고서 생성 및 분석을 수행합니다. 데이터 대시보드 및 리포팅을 지원합니다.

#### StorageService
데이터의 영구 저장과 조회를 담당합니다.

## 설치

### 종속성
이 프로젝트는 외부 라이브러리 의존성이 없습니다. Python 3.7+가 필요합니다.

```bash
# 프로젝트 복제
cd ~/AIOS

# 설치 확인
python --version
```

## 사용법

### 기본 실행

```bash
# AIOS 시작
python -m AIOS

# 테스트 실행
python -m pytest tests/test_core.py
```

### 프로그래밍 방식 사용

```python
from AIOS.core.base import SystemConfig, EventBus
from AIOS.core.services import DataProcessingService, StorageService

# 시스템 구성
config = SystemConfig(
    name="Enterprise Automation",
    version="1.0.0",
    environment="production",
    debug=False
)

# 저장 서비스 활용
storage = StorageService(config)
storage.save('key', 'value')
data = storage.load('key')

# 데이터 처리 서비스 활용
processor = DataProcessingService(config)
processor.add_processor('transform', lambda x: x * 2)
result = processor.execute([1, 2, 3])
```

## 프로젝트 구조

```
AIOS/
├── __init__.py          # 패키지 진입점
├── __main__.py          # 메인 애플리케이션
├── core/                # 핵심 모듈
│   ├── __init__.py
│   ├── base.py          # 베이스 클래스 및 기본 컴포넌트
│   └── services.py      # 비즈니스 서비스 구현
├── tests/               # 테스트 모듈
│   ├── __init__.py
│   └── test_core.py     # 단위 테스트
└── README.md            # 프로젝트 문서
```

## 개발 가이드

### 새 서비스 추가

1. `core/services.py`에서 `BaseService` 클래스를 상속받는 새 클래스를 생성합니다.

```python
class CustomService(BaseService):
    def __init__(self, config: SystemConfig):
        super().__init__(config)
    
    def execute(self, *args, **kwargs):
        # 비즈니스 로직 구현
        self._custom_logic()
```

2. `AIOS` 클래스에서 서비스를 등록합니다.

### 워크플로우 구축

`ProcessOrchestrator`를 사용하여 다단계 워크플로우를 정의합니다.

```python
from core.base import ProcessOrchestrator, EventBus

orchestrator = ProcessOrchestrator(event_bus)
steps = [step1, step2, step3]
orchestrator.start_workflow('WorkflowName', steps)
```

## 팔란티어 스타일 특징

1. **데이터 중심 디자인**: 모든 운영이 데이터 기반으로 이루어짐
2. **유연한 연결성**: 서비스 간 유연한 통신 채널 제공
3. **복제 가능성**: 시스템 전체를 복제하여 확장 가능
4. **중앙 통제**: 복잡한 워크플로우 중앙화 관리
5. **지속 가능한 상태 유지**: 내부 상태 관리와 복구 가능성

## 라이선스

MIT License

## 문의

프로젝트 문제 발생 시 이슈 트래커에 등록해주세요.