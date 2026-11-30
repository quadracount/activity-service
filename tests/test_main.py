import asyncio
import json
import os
import signal
import uuid
from contextlib import asynccontextmanager

import aio_pika
from pymongo import AsyncMongoClient

import main
from main import ActivityService, connect_rabbitmq


def gasto(event_id, description="Gas", group_id="g-depto", occurred_at="2026-11-09T19:30:00Z"):
    return {
        "event_id": event_id,
        "type": "gasto.creado",
        "occurred_at": occurred_at,
        "group_id": group_id,
        "data": {
            "expense_id": "e-1",
            "description": description,
            "amount": 18000,
            "paid_by": "u-sofia",
            "paid_by_name": "Sofía",
            "shares": [{"user_id": "u-sofia", "amount": 18000}],
            "source": "MANUAL",
        },
    }


class FakeMessage:
    """Mensaje de aio-pika: registra si se confirmó, se devolvió a la cola o se descartó."""

    def __init__(self, body, reply_to=None, correlation_id=None):
        self.body = json.dumps(body).encode() if not isinstance(body, bytes) else body
        self.reply_to = reply_to
        self.correlation_id = correlation_id
        self.result = None

    async def ack(self):
        self.result = "ack"

    async def nack(self, requeue):
        self.result = f"nack(requeue={requeue})"

    async def reject(self, requeue):
        self.result = f"reject(requeue={requeue})"

    @asynccontextmanager
    async def process(self):
        yield
        self.result = "ack"


class FakeExchange:
    def __init__(self):
        self.published = []

    async def publish(self, message, routing_key):
        self.published.append((json.loads(message.body), message.correlation_id, routing_key))


@asynccontextmanager
async def service_with_db(mongo_url):
    client = AsyncMongoClient(mongo_url)
    db = client[f"activity_test_{uuid.uuid4().hex}"]
    service = ActivityService(db["entries"])
    await service.ensure_indexes()
    try:
        yield service
    finally:
        await client.drop_database(db.name)
        await client.close()


def test_on_event_anota_una_sola_vez(mongo_url):
    async def run():
        async with service_with_db(mongo_url) as service:
            first = FakeMessage(gasto("ev-1"))
            await service.on_event(first)
            repeated = FakeMessage(gasto("ev-1"))
            await service.on_event(repeated)

            assert first.result == "ack"
            assert repeated.result == "ack"  # repetido: se confirma, no se anota dos veces
            assert await service.entries.count_documents({}) == 1

    asyncio.run(run())


def test_on_event_descarta_lo_invalido_e_ignora_tipos_desconocidos(mongo_url):
    async def run():
        async with service_with_db(mongo_url) as service:
            invalid = FakeMessage(b"no es json")
            await service.on_event(invalid)
            assert invalid.result == "reject(requeue=False)"

            missing_fields = FakeMessage({"type": "gasto.creado"})
            await service.on_event(missing_fields)
            assert missing_fields.result == "reject(requeue=False)"

            unknown = FakeMessage({**gasto("ev-2"), "type": "otro.evento"})
            await service.on_event(unknown)
            assert unknown.result == "ack"
            assert await service.entries.count_documents({}) == 0

    asyncio.run(run())


def test_on_event_devuelve_a_la_cola_si_mongo_falla():
    class BrokenEntries:
        async def insert_one(self, _):
            raise RuntimeError("Mongo caído")

    async def run():
        message = FakeMessage(gasto("ev-3"))
        await ActivityService(BrokenEntries()).on_event(message)
        assert message.result == "nack(requeue=True)"

    asyncio.run(run())


def test_feeds_ordenados_y_con_limite(mongo_url):
    async def run():
        async with service_with_db(mongo_url) as service:
            for i, (group, day) in enumerate([("g-depto", "07"), ("g-depto", "09"), ("g-otro", "08")]):
                await service.on_event(
                    FakeMessage(gasto(f"ev-{i}", f"Gasto {i}", group, f"2026-11-{day}T10:00:00Z"))
                )

            feed = await service.get_feed({"groupId": "g-depto"})
            assert [e["groupId"] for e in feed] == ["g-depto", "g-depto"]
            assert feed[0]["createdAt"] > feed[1]["createdAt"]  # más reciente primero

            combined = await service.get_user_feed({"groupIds": ["g-depto", "g-otro"], "limit": 2})
            assert len(combined) == 2
            assert await service.get_user_feed({}) == []

    asyncio.run(run())


def test_on_rpc_responde_con_el_formato_de_nestjs(mongo_url):
    async def run():
        async with service_with_db(mongo_url) as service:
            await service.on_event(FakeMessage(gasto("ev-1")))
            exchange = FakeExchange()

            ok = FakeMessage(
                {"pattern": "activity.get_feed", "data": {"groupId": "g-depto"}, "id": "req-1"},
                reply_to="cola-respuesta",
                correlation_id="corr-1",
            )
            await service.on_rpc(ok, exchange)
            reply, correlation_id, routing_key = exchange.published[-1]
            assert reply["id"] == "req-1"
            assert reply["isDisposed"] is True
            assert len(reply["response"]) == 1
            assert (correlation_id, routing_key) == ("corr-1", "cola-respuesta")

            unknown = FakeMessage({"pattern": "otro", "id": "req-2"}, reply_to="cola-respuesta")
            await service.on_rpc(unknown, exchange)
            assert "Patrón desconocido" in exchange.published[-1][0]["err"]

            # Sin groupId el handler falla: se responde el error en vez de colgar al BFF
            broken = FakeMessage({"pattern": "activity.get_feed", "data": {}, "id": "req-3"}, reply_to="x")
            await service.on_rpc(broken, exchange)
            assert exchange.published[-1][0]["id"] == "req-3"
            assert "err" in exchange.published[-1][0]

            # Sin reply_to no hay a quién responder
            before = len(exchange.published)
            await service.on_rpc(FakeMessage({"pattern": "activity.get_feed", "data": {"groupId": "g"}}), exchange)
            assert len(exchange.published) == before

    asyncio.run(run())


def test_connect_rabbitmq_reintenta_hasta_conectar(monkeypatch):
    attempts = []

    async def fake_connect(url):
        attempts.append(url)
        if len(attempts) == 1:
            raise ConnectionError("todavía no")
        return "conexión"

    async def no_sleep(_):
        pass

    monkeypatch.setattr(main.aio_pika, "connect_robust", fake_connect)
    monkeypatch.setattr(main.asyncio, "sleep", no_sleep)
    assert asyncio.run(connect_rabbitmq("amqp://x")) == "conexión"
    assert len(attempts) == 2


def test_main_de_punta_a_punta(mongo_url, rabbitmq_url, monkeypatch):
    """El servicio completo: anota un evento de RabbitMQ y responde una consulta request-reply."""
    monkeypatch.setenv("MONGO_URL", mongo_url)
    monkeypatch.setenv("MONGO_DB", f"activity_e2e_{uuid.uuid4().hex}")
    monkeypatch.setenv("RABBITMQ_URL", rabbitmq_url)

    async def run():
        task = asyncio.create_task(main.main())
        connection = await aio_pika.connect_robust(rabbitmq_url)
        channel = await connection.channel()

        # Espera a que el servicio declare sus colas
        for _ in range(100):
            try:
                await channel.get_queue(main.RPC_QUEUE, ensure=True)
                break
            except aio_pika.exceptions.ChannelClosed:
                channel = await connection.channel()
                await asyncio.sleep(0.1)

        exchange = await channel.get_exchange(main.EVENTS_EXCHANGE)
        await exchange.publish(aio_pika.Message(body=json.dumps(gasto("ev-e2e")).encode()), routing_key="gasto.creado")

        replies = await channel.declare_queue(exclusive=True)
        for _ in range(100):
            await channel.default_exchange.publish(
                aio_pika.Message(
                    body=json.dumps({"pattern": "activity.get_feed", "data": {"groupId": "g-depto"}, "id": "r"}).encode(),
                    reply_to=replies.name,
                    correlation_id="c-1",
                ),
                routing_key=main.RPC_QUEUE,
            )
            message = None
            for _ in range(100):  # get() no espera: se reintenta hasta que llegue la respuesta
                message = await replies.get(no_ack=True, fail=False)
                if message:
                    break
                await asyncio.sleep(0.05)
            reply = json.loads(message.body)
            if reply["response"]:
                break
            await asyncio.sleep(0.1)

        assert message.correlation_id == "c-1"
        assert reply["response"][0]["text"]

        os.kill(os.getpid(), signal.SIGTERM)  # main se detiene de forma ordenada
        await asyncio.wait_for(task, timeout=10)
        await connection.close()

    asyncio.run(run())
