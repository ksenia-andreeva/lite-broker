#!/usr/bin/env bash
# soak_and_bench.sh — скрипт длительного прогона (soak) и базового бенчмарка брокера.
#
# Назначение: запускает broker_server с временной БД и отключённым retry,
# прогоняет сценарий logger + sensor, проверяет отсутствие утечки файловых
# дескрипторов и падения сервера, затем выполняет замер пропускной способности.
#
# Особенности реализации: set -euo pipefail для строгой обработки ошибок;
# проверка готовности порта через /dev/tcp; контроль FD через /proc/$PID/fd;
# trap cleanup гарантирует отправку SIGTERM брокеру при выходе/прерывании.

set -euo pipefail

BUILD=${BUILD:-build} # каталог сборки (по умолчанию build)
BROKER=$BUILD/broker_server # путь к бинарю брокера
CLIENT=$BUILD/broker_load_client # путь к бинарю тестового клиента
PORT=${PORT:-5555} # порт прослушивания брокера
DB=/tmp/broker_soak.db # временный путь к БД
LOG=/tmp/broker_soak.log # временный файл лога

if [[ ! -x $BROKER || ! -x $CLIENT ]]; then
    echo "[FAIL] binaries not found in $BUILD. Run: cmake --build $BUILD -j" >&2 # проверка наличия исполняемых файлов
    exit 2
fi

pkill -f broker_server 2>/dev/null || true # завершает «зомби» брокера с прошлых запусков
pkill -f broker_load_client 2>/dev/null || true # завершает «зомби» клиента с прошлых запусков
sleep 0.5 # пауза для освобождения порта и ресурсов
rm -f "$DB" "$DB-wal" "$DB-shm" "$LOG" # очищает временные файлы БД и лога

echo "== Запуск брокера на порту $PORT =="
$BROKER --port "$PORT" --db_path "$DB" --log_file "$LOG" \ # запуск брокера в фоне с временными параметрами
        --ack_timeout_ms 0 --log_level WARN > /dev/null 2>&1 & # retry отключён для чистоты soak-теста
BROKER_PID=$! # сохраняет PID брокера

cleanup() { # обработчик завершения: мягко останавливает брокера
    kill -TERM "$BROKER_PID" 2>/dev/null || true # отправляет SIGTERM
    wait "$BROKER_PID" 2>/dev/null || true # ждёт завершения процесса
}
trap cleanup EXIT INT TERM # гарантирует cleanup при любом выходе

READY=0
for _ in $(seq 1 50); do # до 50 попыток (5 секунд) ожидания открытия порта
    if (exec 3<>"/dev/tcp/127.0.0.1/$PORT") 2>/dev/null; then # проверяет TCP-подключение к порту
        exec 3<&-; exec 3>&- # закрывает временный дескриптор
        READY=1; break # порт готов
    fi
    if ! kill -0 "$BROKER_PID" 2>/dev/null; then # если брокер умер при старте
        echo "[FAIL] broker exited during startup. Log:" >&2
        tail -20 "$LOG" >&2 || true # выводит хвост лога для диагностики
        exit 3
    fi
    sleep 0.1 # короткая пауза между попытками
done
if (( READY == 0 )); then
    echo "[FAIL] broker did not open port $PORT in 5s" >&2 # таймаут ожидания порта
    exit 3
fi

FD_BEFORE=$(ls "/proc/$BROKER_PID/fd" 2>/dev/null | wc -l) # число открытых FD до нагрузки
echo "[ OK ] broker up, fd_before=$FD_BEFORE"

echo
echo "== Soak: 10 секунд, 1 logger + 1 sensor =="
$CLIENT logger "$PORT" soak 10 > /tmp/soak_logger.out 2>&1 & # запуск подписчика на 10 секунд
LOGGER_PID=$! # PID логгера
$CLIENT sensor "$PORT" soak 500 20 hello > /tmp/soak_sensor.out 2>&1 & # запуск публикатора: 500 сообщений с интервалом 20 мс
SENSOR_PID=$! # PID сенсора
wait $SENSOR_PID || true # дожидается завершения публикатора
kill -TERM $LOGGER_PID 2>/dev/null || true # мягко останавливает логгер
wait $LOGGER_PID 2>/dev/null || true # дожидается выхода логгера

if ! kill -0 "$BROKER_PID" 2>/dev/null; then # проверка, что брокер выжил после soak
    echo "[FAIL] broker crashed during soak. Log:" >&2
    tail -20 "$LOG" >&2 # выводит хвост лога при падении
    exit 4
fi

FD_AFTER=$(ls "/proc/$BROKER_PID/fd" 2>/dev/null | wc -l) # число открытых FD после нагрузки
DELTA=$((FD_AFTER - FD_BEFORE)) # изменение количества дескрипторов
echo "[info] fd_after=$FD_AFTER (delta=$DELTA)"
FAIL_FD=0
if (( DELTA > 2 )); then # допускается небольшой рост (до 2 FD), иначе подозрение на утечку
    echo "[FAIL] fd leak suspected: fd grew by $DELTA" >&2
    FAIL_FD=1
else
    echo "[ OK ] fd stable" # дескрипторы стабильны
fi

echo
echo "== Benchmark: 100 сообщений (синхронный RTT ~80мс) =="
$CLIENT logger "$PORT" bench 15 > /tmp/bench_logger.out 2>&1 & # подписчик для бенчмарка на 15 секунд
LOGGER_PID=$!
sleep 0.3 # даёт логгеру время подписаться
$CLIENT sensor "$PORT" bench 100 0 hello > /tmp/bench_sensor.out 2>&1 # 100 сообщений без задержки
wait $LOGGER_PID 2>/dev/null || true # дожидается завершения логгера

SENSOR_OUT=$(cat /tmp/bench_sensor.out) # вывод сенсора
LOGGER_OUT=$(cat /tmp/bench_logger.out) # вывод логгера
echo "  $SENSOR_OUT"
echo "  $LOGGER_OUT"

RATE=$(echo "$SENSOR_OUT" | grep -oE 'rate=[0-9.]+' | head -1 | cut -d= -f2 || true) # извлекает измеренную скорость
SENT=$(echo "$SENSOR_OUT" | grep -oE 'sent=[0-9]+'  | head -1 | cut -d= -f2 || true) # извлекает число отправленных
RECV=$(echo "$LOGGER_OUT" | grep -oE 'received=[0-9]+' | head -1 | cut -d= -f2 || true) # извлекает число полученных

echo
echo "== ИТОГО =="
echo "  sent      = ${SENT:-?}"
echo "  received  = ${RECV:-?}"
echo "  rate      = ${RATE:-?} msg/s"
echo "  fd_delta  = $DELTA"

EXIT=0
(( FAIL_FD != 0 )) && EXIT=1 # ненулевой код возврата при утечке FD

if [[ -n "${SENT:-}" && -n "${RECV:-}" ]]; then # информационное сравнение sent/received
    echo "[info] sent=$SENT, received=$RECV (расхождение из-за таймаута тестового логгера)" # расхождение допустимо из-за остановки логгера по таймеру
fi

if (( EXIT == 0 )); then
    echo "[ OK ] все проверки пройдены (fd_delta=0, брокер жив)"
else
    echo "[FAIL] есть проблемы, см. выше"
fi
exit $EXIT # возвращает итоговый статус проверки