<h1 align="center">Clod Core</h1>

<p align="center">
  Ядро клиентов Clod Clash — форк стабильного <a href="https://github.com/MetaCubeX/mihomo">Mihomo</a> от MetaCubeX.
  <br>
  The core of the Clod Clash clients, a fork of stable Mihomo by MetaCubeX.
</p>

<p align="center">
  <a href="https://github.com/Mrvibecodic/clod-clash">Клиент для Windows, macOS и Linux</a> ·
  <a href="https://github.com/Mrvibecodic/clod-clash-android">Клиент для Android</a> ·
  <a href="https://t.me/+8BJQXYXYLqM4YWYy">Чат</a>
</p>

## Что это

За основу взят стабильный выпуск Mihomo, поверх него — наши правки. Конфиги, протоколы,
правила и API — те же, что у Mihomo, его
[документация](https://wiki.metacubex.one/) и
[пример конфига](https://github.com/MetaCubeX/mihomo/blob/Alpha/docs/config.yaml) подходят и здесь.

Ядро уже встроено в клиенты, отдельно его ставить не нужно.

## Чем отличается от Mihomo

- **Серверы не «мигают» мёртвыми.** Случайный сбой проверки перепроверяется, пропажа своей сети не
  считается поломкой серверов.
- **Автовыбор быстрее уходит с замолчавшего сервера** и предпочитает стабильные серверы нестабильным.
- **gRPC, XHTTP и Hysteria2 не застревают** на зависшем или медленном соединении.
- **Свежие TLS-отпечатки** браузеров.
- **Меньше памяти и быстрее запуск** с правилами по спискам сайтов.
- **Проверка задержки запросом GET** — по желанию провайдера, настраивается в шаблоне подписки.
- **Android:** ядро спокойно переживает сон телефона и смену сети.

Подробнее — в документации клиентов: [ПК](https://mrvibecodic.github.io/clod-clash/ru/docs/provider/core/) ·
[Android](https://mrvibecodic.github.io/clod-clash-android/ru/docs/provider/core).

## Ветки и выпуски

- `main` — ядро для ПК. Выпуски `core-v<версия Mihomo>-clod.<номер>` лежат в
  [Releases](https://github.com/Mrvibecodic/clod-core/releases).
- `android` — ядро для Android, собирается вместе с приложением.

## Сборка

Нужен Go 1.26.

```shell
git clone https://github.com/Mrvibecodic/clod-core.git
cd clod-core
go build -tags with_gvisor
```

## Основа и благодарности

Clod Core существует благодаря [Mihomo](https://github.com/MetaCubeX/mihomo) и его авторам, история
их работы сохранена в этом репозитории. Mihomo, в свою очередь, благодарит:

- [Dreamacro/clash](https://github.com/Dreamacro/clash)
- [SagerNet/sing-box](https://github.com/SagerNet/sing-box)
- [riobard/go-shadowsocks2](https://github.com/riobard/go-shadowsocks2)
- [v2ray/v2ray-core](https://github.com/v2ray/v2ray-core)
- [WireGuard/wireguard-go](https://github.com/WireGuard/wireguard-go)
- [yaling888/clash-plus-pro](https://github.com/yaling888/clash)

## Лицензия

GPL-3.0, как и у Mihomo, — см. [LICENSE](LICENSE). Условие авторов Mihomo:

> In addition, any downstream projects not affiliated with `MetaCubeX` shall not contain the word `mihomo` in their names.
