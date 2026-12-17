import sse from "k6/x/sse"
import {check} from "k6"

// Two SSE connections open at the same time in one VU, which sse.open() can't do.
export default async function () {
    const url = "https://echo.websocket.org/.sse"
    const params = {
        headers: {
            "Authorization": "Bearer XXXX"
        },
        tags: {"my_k6s_tag": "hello sse"},
        timeout: "10s",
    }

    const first = sse.openAsync(url, params)
    const second = sse.openAsync(url, params)

    for (const [name, client] of [["first", first], ["second", second]]) {
        client.on('open', (response) => console.log(`${name} connected, status ${response.status}`))
        client.on('event', (event) => console.log(`${name} event id=${event.id}, name=${event.name}, data=${event.data}`))
        client.on('error', (e) => console.log(`${name} error: ${e.error()}`))
    }

    // Wait for the 4th event on each connection, then close both
    await Promise.all([first, second].map(async (client) => {
        await client.waitFor((event) => parseInt(event.id) === 4, '10s')
        client.close()
    }))

    const responses = await Promise.all([first.closed, second.closed])
    check(responses, {"status is 200": (r) => r.every((response) => response.status === 200)})
}
