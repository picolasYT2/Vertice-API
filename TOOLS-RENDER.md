# Búsquedas, descargas y herramientas

El contenedor instala un trabajador Python sin credenciales de usuario. Las rutas siguen requiriendo una clave de Vértice con el ámbito correspondiente. La ruta `/v1/download/resolve` admite otros sitios públicos de la lista permitida en el trabajador. Las descargas requieren `authorized=true` y una URL HTTPS de la plataforma indicada. Devuelven metadatos y enlaces temporales de medios públicos. Algunos enlaces pueden caducar o requerir la misma conexión de red.

## Fuentes

- Búsqueda web con DuckDuckGo, imágenes con Openverse, noticias con Google News RSS, anime con Jikan y respaldo AniList, películas con Wikidata y música con metadatos de iTunes. YouTube consulta su página pública y usa yt-dlp como respaldo.
- Extracción de medios con yt-dlp y respaldo gallery-dl para publicaciones y galerías públicas. Para Reels existe una alternativa de metadatos Open Graph basada en el enfoque del proyecto [Instagram-reels-downloader](https://github.com/Okramjimmy/Instagram-reels-downloader). Su licencia MIT se incluye en `licenses/instagram-reels-downloader-MIT.txt`.
- [Maglev](https://github.com/Kaos599/Maglev) es una aplicación Android GPL-3.0. Se tomó como referencia su selección de plataformas. El servidor usa yt-dlp y no incorpora su código Android o GPL.
- OCR con Tesseract en español e inglés. Redimensionado y conversión de imágenes con Pillow. Eliminación de fondo con U²-Net small mediante ONNX Runtime. La imagen del contenedor incorpora el modelo descargado y verifica su SHA-256. Existe el modo opcional `edge-color` para fondos uniformes.
- Traducción mediante MyMemory, que recibe el texto enviado. Sus límites públicos pueden cambiar. La conversión PDF a texto usa Poppler, y la conversión multimedia usa FFmpeg.

## Parámetros

Las búsquedas aceptan `q` y `limit` (1–20). Para archivos se envía JSON con `base64` y opciones como `width`, `height`, `format`, `input_format`, `language` o `method`. La compresión admite ZIP o GZIP. La conversión de imágenes admite PNG, JPEG y WebP. Los archivos de entrada y salida tienen un límite de 8 MiB. Los procesos se ejecutan de a uno con límites de tiempo.

Las plataformas pueden bloquear accesos desde centros de datos, requerir autenticación o cambiar sus interfaces. En esos casos se devuelve un error. No se utilizan cookies de usuarios ni cuentas compartidas. Solo deben descargarse contenidos propios o autorizados.
