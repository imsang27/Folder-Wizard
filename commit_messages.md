# 폴더 마법사 (Folder Wizard) 변경사항

## 1. 코드 변경사항
### feat: 폴더 마법사 기능 개선 및 안정성 강화

#### 주요 변경사항:
1. 진행 상황 모니터링 상세화
   - `update_progress`: 실시간 진행 상황 업데이트
   - `count_total_files`: 처리할 총 파일 수 계산
   - 현재 처리 중인 파일 상태 표시
   - 예상 남은 시간 계산
   - 경과 시간 추적
   - 일시 정지 시간 추적

2. 오류 로깅 및 통계 기능 강화
   - `show_operation_stats`: 작업 통계 표시
   - `analyze_move_types`: 작업 유형 분석
   - 성공/실패율 계산
   - 오류 유형별 분류
   - 파일당 평균 처리 시간 계산

3. 작업 제어 기능 추가
   - `pause_operation`: 작업 일시 정지
   - `resume_operation`: 작업 재개
   - `handle_keyboard_interrupt`: Ctrl+C 처리
   - `cancel_operation`: 작업 취소
   - `rollback_operation`: 작업 롤백

4. 작업 이력 관리 개선
   - `show_operation_history`: 작업 이력 표시
   - `get_operation_by_id`: ID로 작업 검색
   - `get_operation_by_timestamp`: 타임스탬프로 작업 검색
   - `list_recent_operations`: 최근 작업 목록 조회
   - 작업 유형 분석 (상향/하향/수평 이동)
   - 상세 시간 기록
   - 이동 이력 상세 관리

5. 도움말 시스템 추가
   - `show_help`: 도움말 표시
   - `display_menu`: 개선된 메뉴 표시
   - 기능별 상세 설명
   - 단축키 가이드
   - 사용 예시

6. 안전 기능 추가
   - `handle_filename_conflict`: 파일명 충돌 해결
   - `start_operation`: 작업 시작 설정
   - `end_operation`: 작업 종료 처리
   - `remove_empty_folders`: 빈 폴더 삭제
   - 실패 시 자동 롤백
   - 작업 로깅 및 추적
   - 데이터 손실 방지

7. 로깅 시스템 개선 (OperationLogger 클래스)
   - `create_operation_log`: 새로운 작업 로그 생성
   - `log_file_move`: 파일 이동 기록
   - `complete_operation`: 작업 완료 표시
   - `save_log`: 로그 데이터 저장
   - `get_log_file`: 작업 ID로 로그 파일 찾기
   - JSON 기반 로깅 구조로 변경
   - 타임스탬프 기반 작업 추적
   - 작업 상태 관리 개선

8. 파일 처리 기능 개선
   - `process_up_movement`: 상위 폴더로 파일 이동
   - `process_down_movement`: 하위 폴더로 파일 이동
   - `remove_chars`: 파일명에서 문자 제거
   - `get_path_input`: 경로 입력 처리

9. 사용자 인터페이스 개선
   - 메뉴 설명 개선
   - 실시간 진행 상황 업데이트
   - 작업 통계 상세화
   - 오류 메시지 상세화

## 2. 문서 변경사항
### docs: Add comprehensive project documentation

#### PRD.md 업데이트
1. 제품 개요 및 목적 정의

2. 주요 기능 상세 명세
   - 폴더 구조 상/하향 이동 (3.1, 3.2)
   - 공통 기능 (3.3) 확장
     - 진행 상황 모니터링 상세화
     - 오류 로깅 및 통계 세분화
     - 작업 제어 기능
     - 작업 유형 분석

3. 사용자 인터페이스 (4장)
   - 메인 메뉴 (4.1) 개선
     - 작업 이력 보기 추가
     - 도움말 메뉴 추가
     - 사용 예시 추가
   - 작업 관리 (4.3) 상세화
     - 작업 이력 조회 정보 확장
     - 실시간 모니터링 항목
     - 작업 시간 정보

4. 기술 요구사항 명시 (5장)
5. 구현 계획 수립 (6장)
6. 안전 기능 명세 (7장)
   - 로그 추적 기능
   - 자동 롤백 기능
   - 파일명 충돌 해결
   - 작업 중단/재개 기능
   - 데이터 손실 방지 기능

#### README.md 추가
1. 프로젝트 소개
   - 주요 기능 설명
   - 사용 예시
   - 기능별 상세 설명

2. 설치 및 사용 방법
   - 시스템 요구사항
   - 설치 가이드
   - 실행 방법
   - 단축키 설명

3. 프로젝트 정보
   - 안전 기능 설명
   - 주의사항 안내
   - 라이선스 정보
   - 기여 방법

### 특징
- PRD: 개발자 중심의 상세 기능 명세
- README: 사용자 중심의 실용적 가이드
- 두 문서 모두 프로젝트의 안정성과 사용성 강조