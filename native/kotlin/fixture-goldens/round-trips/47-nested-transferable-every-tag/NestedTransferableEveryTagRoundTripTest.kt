// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package com.example.app.roundtrip

import com.aws.blocks.kotlin.Blocks
import com.aws.blocks.kotlin.BlocksClient
import com.aws.blocks.kotlin.BlocksServer
import com.example.app.Api
import com.sun.net.httpserver.HttpServer
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.shouldBe
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import java.net.InetSocketAddress

private fun json(text: String): JsonElement = Json.parseToJsonElement(text)

/** A JSON-RPC server on a free port that answers each method with [results]; it stops after [block]. */
private fun withServer(results: Map<String, String>, block: (BlocksClient) -> Unit) {
    val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
    server.createContext("/") { exchange ->
        val request = Json.parseToJsonElement(exchange.requestBody.readBytes().decodeToString()).jsonObject
        val result = results.getValue(request.getValue("method").jsonPrimitive.content)
        val body = """{"jsonrpc":"2.0","id":${request["id"]},"result":$result}""".encodeToByteArray()
        exchange.responseHeaders.add("Content-Type", "application/json")
        exchange.sendResponseHeaders(200, body.size.toLong())
        exchange.responseBody.use { it.write(body) }
    }
    server.start()
    try {
        block(Blocks(BlocksServer(name = "local", url = "http://127.0.0.1:${server.address.port}")).client())
    } finally {
        server.stop(0)
    }
}

private const val OIDC_CLIENT = """{
  "providers": ["google"],
  "providerConfigs": { "google": { "authorizeUrl": "https://accounts.example.com/authorize", "clientId": "id", "scopes": ["openid"], "kind": "oidc" } },
  "exchangePath": "/auth/exchange",
  "signOutPath": "/auth/sign-out",
  "signInBasePath": "/auth/sign-in",
  "authorizeParamsBasePath": "/auth/authorize-params",
  "callbackPath": "/auth/callback"
}"""

private const val WIDGET = """{"__blocks":"example-widget/handle","id":"w-1","nested":{"n":[1,2]}}"""

private fun handles(maybeWidget: String?): String = """{
  "channel": { "channel": "notes", "wsUrl": "ws://127.0.0.1:1/ws", "token": "t" },
  "download": { "url": "https://files.example.com/a.txt" },
  "upload": { "url": "https://files.example.com/b.txt", "contentType": "text/plain" },
  "client": $OIDC_CLIENT,
  "widget": $WIDGET${if (maybeWidget != null) ""","maybeWidget": $maybeWidget""" else ""}
}"""

/**
 * Fixture 47: a result model with one property per transferable tag the Kotlin runtime knows,
 * plus an unbound tag. Every known tag hydrates in place, and the unbound one decodes as the raw
 * value it was sent as, where its serializer used to throw `Unknown transferable`.
 */
class NestedTransferableEveryTagRoundTripTest : FunSpec({

    test("getHandles() hydrates every known tag and keeps an unbound one as its raw JSON") {
        withServer(mapOf("api.getHandles" to handles(maybeWidget = WIDGET))) { client ->
            runBlocking {
                val result = Api(client).getHandles()
                result.channel.channel shouldBe "notes"
                result.download.url shouldBe "https://files.example.com/a.txt"
                result.upload.url shouldBe "https://files.example.com/b.txt"
                result.client.providers shouldBe listOf("google")
                result.widget shouldBe json(WIDGET)
                result.maybeWidget shouldBe json(WIDGET)
            }
        }
    }

    test("getHandles() leaves an absent optional unbound tag null") {
        withServer(mapOf("api.getHandles" to handles(maybeWidget = null))) { client ->
            runBlocking {
                Api(client).getHandles().maybeWidget shouldBe null
            }
        }
    }
})
