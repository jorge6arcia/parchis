# Parchís en familia

Parchís español para el navegador: tablero de 4 o 6, por parejas, 1 contra 1 con dos colores, contra el ordenador o entre varios móviles con un código y una sala para elegir modo y colores.

- `index.html`: todo el juego: reglas (objeto `E`), tablero, estilos, sala y partidas a distancia. Va en un solo archivo para que nunca se mezclen versiones. Las partidas usan servidores MQTT públicos; solo se envían las jugadas.
- `mqtt.min.js`: [MQTT.js](https://github.com/mqttjs/MQTT.js) 5.18.1, licencia MIT.

No necesita compilación: se publica tal cual con GitHub Pages.
