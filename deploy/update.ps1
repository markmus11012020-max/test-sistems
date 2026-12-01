# Быстрое обновление сервиса на VPS: залить server.py и перезапустить unit.
# Запускать из корня репозитория.
scp server.py aillix:/opt/sistems/server.py
ssh aillix "sudo systemctl restart sistems"
Start-Sleep -Seconds 1
curl.exe -s "https://aillix.ru/sistems/api"
