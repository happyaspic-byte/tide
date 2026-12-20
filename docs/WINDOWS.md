# Windows 10·11 x64에서 Tide 시작하기

Intel·AMD 64비트 PC용 안내다. ZIP에 든 실행 파일에는 코드 서명이 없다. 출처와 배포자가 제공한 SHA-256을 확인하고, 처음에는 백업한 파일의 사본으로 시험한다.

## 1. 두 기기 연결하기

1. 각 기기에 [Tailscale](https://tailscale.com/download/windows)을 설치하고 같은 네트워크(tailnet)에 로그인한다. 상대 기기가 NAS라면 NAS에서도 Tailscale과 Tide를 실행한다.
2. Windows에서 Tide ZIP을 마우스 오른쪽 버튼으로 눌러 **모두 압축 풀기**를 선택한다. 실행 파일은 동기화 폴더 밖에 둔다.
3. **Start-Tide.cmd**를 더블클릭한다. 검은 창에 관리 API 주소가 표시되면 해당 창을 열어 둔다.
4. 같은 PC에서 Edge나 Chrome으로 [http://127.0.0.1:8787/](http://127.0.0.1:8787/)을 연다. 이 주소는 각 기기에서 자기 자신을 가리킨다.

## 2. 폴더 하나 공유하기

- **원본 기기**에서 시험용 폴더를 만들고 작은 텍스트 파일을 넣는다. 대시보드에 실제 전체 경로(예시 `D:\TideTest`)를 입력해 **폴더 추가**를 누른다. 폴더 카드의 **초대 링크**를 눌러 링크를 복사한다.
- **받는 기기**에서는 **초대 링크로 합류**에 링크를 붙여 넣고 별도의 빈 폴더 경로를 입력한 뒤 **합류**를 누른다. 이미 초대받았다면 이 단계부터 진행한다. 같은 폴더를 양쪽에 따로 추가하지 않는다.
- 받는 쪽에 파일이 나타나면 열어서 내용을 확인한다. 일반 초대는 양방향이라 삭제도 상대편에 반영된다. 원본 쪽 승인이 필요한 공유에는 **읽기전용 초대**를 사용한다.

초대 링크에는 폴더 키가 들어 있다. 기본적으로 24시간 동안 한 번만 쓸 수 있다. 신뢰하는 상대에게만 전달한다. Linux 폴더를 Windows로 받을 때는 대소문자만 다른 두 파일이나 Windows에서 사용할 수 없는 이름을 피한다.

## 3. 종료와 재실행

검은 창에서 **Ctrl+C**를 누른다. 재부팅 후에는 같은 시작 파일을 실행하면 된다. 기기 정보와 동기화 기록은 `%LOCALAPPDATA%\Tide`에 남는다. 이 폴더를 동기화하지 않는다.

## 시작 파일 없이 PowerShell 사용하기

압축을 푼 폴더의 빈 공간을 오른쪽 클릭해 터미널을 열고 PowerShell에서 실행한다. 이미 실행 중이면 중복으로 실행하지 않는다.

```powershell
$ip = tailscale ip -4
if (-not $ip) { throw "Tailscale 연결을 확인하세요." }
.\tide.exe serve --data-dir "$env:LOCALAPPDATA\Tide" --listen "$($ip):7654" --advertise-addr "$($ip):7654" --api-listen "127.0.0.1:8787"
```

다른 PowerShell 창에서 같은 폴더로 이동해 `.\tidectl.exe status`로 상태를 확인할 수 있다.

- 시작 파일은 Tailscale의 기본 설치 경로 `%ProgramFiles%\Tailscale`을 사용한다. 설치 위치가 다르면 위 명령에서 `tailscale`을 `& "설치한 경로\tailscale.exe"`로 바꾼다.
- 합류 대기가 계속되면 두 기기의 Tailscale 연결과 원본 기기에서 Tide가 실행 중인지 확인한다. PowerShell에서 `Test-NetConnection 100.64.0.2 -Port 7654`의 IP를 상대 기기의 실제 Tailscale IPv4로 바꿔 확인한다. 피어 통신은 신뢰하는 Tailscale 기기 사이의 TCP 7654만 허용한다. 관리 포트 8787은 외부에 열 필요가 없다.
- GitHub의 **Code → Download ZIP**은 소스 묶음이다. 소스를 직접 빌드하려면 Rust stable 1.89 이상과 Visual Studio의 C++ 데스크톱 빌드 도구를 설치한다. 저장소 루트에서 `cargo build --release --locked -p tide-cli`를 실행한 뒤 `scripts\Start-Tide.cmd`를 `target\release`로 복사한다.
