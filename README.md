# Parchís en familia

Parchís español para el navegador: tablero de 4 o 6, por parejas, 1 contra 1 con dos colores, contra el ordenador o entre varios móviles con un código.

- `index.html`: reglas (objeto `E`), tablero, estilos y pantallas.
- `net.js`: partidas a distancia. Usa servidores MQTT públicos; solo se envían las jugadas.
- `mqtt.min.js`: [MQTT.js](https://github.com/mqttjs/MQTT.js) 5.18.1, licencia MIT.

No necesita compilación: se publica tal cual con GitHub Pages.
