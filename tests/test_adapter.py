import asyncio
import sys
from contextvars import ContextVar
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from gateway.stream_consumer import GatewayStreamConsumer, StreamConsumerConfig
from telegram import Update
from telegram.error import BadRequest
from telegram.ext import ApplicationHandlerStop

PLUGIN_DIR = Path(__file__).resolve().parents[1]
for path in (PLUGIN_DIR,):
    if str(path) not in sys.path:
        sys.path.insert(0, str(path))

from gateway.platforms.base import SendResult
from gateway.session_envelope import _native_metadata
from hermes_cli.plugins import PluginContext, PluginManager, PluginManifest
from plugins.platforms.telegram import adapter as telegram_base

import reaction_context
from adapter import (
    GuestEditError,
    GuestTelegramAdapter,
    _build_adapter,
    _wire_guest_handler,
    guest_chat_id,
    is_guest_chat_id,
    register,
)


@pytest.fixture
def adapter():
    instance = object.__new__(GuestTelegramAdapter)
    instance._bot = SimpleNamespace(
        first_name="Test Bot",
        _post=AsyncMock(return_value={"inline_message_id": "guest-inline-1"}),
        do_api_request=AsyncMock(return_value=True),
    )
    instance._guest_queries = {}
    instance._answer_attempted_query_ids = {}
    instance._status_message_ids = {}
    return instance


def test_guest_chat_ids_are_namespaced_and_round_trip():
    chat_id = guest_chat_id("query-123")

    assert chat_id == "guest:query-123"
    assert is_guest_chat_id(chat_id)
    assert not is_guest_chat_id("16715013")


@pytest.fixture(autouse=True)
def isolated_reaction_context(tmp_path, monkeypatch):
    monkeypatch.setattr(
        reaction_context,
        "_store_path",
        lambda: str(tmp_path / "telegram-reaction-context.sqlite3"),
    )


@pytest.fixture
def reaction_adapter():
    instance = object.__new__(GuestTelegramAdapter)
    instance.config = SimpleNamespace(extra={
        "dm_topics": [{
            "chat_id": "16715013",
            "topics": [{"name": "Securo", "thread_id": "2446110", "skill": "securo"}],
        }]
    })
    instance._reaction_handler_apps = set()
    instance._dm_topics = {"16715013:Securo": 2446110}
    instance._dm_topics_config = instance.config.extra["dm_topics"]
    instance.platform = telegram_base.Platform.TELEGRAM
    instance.gateway_runner = None
    instance._guest_queries = {}
    instance._answer_attempted_query_ids = {}
    instance._status_message_ids = {}
    instance._message_handler = AsyncMock()
    instance._authorization_check = lambda *args, **kwargs: True
    instance._topic_recovery_fn = None
    instance._active_sessions = {}
    instance._pending_messages = {}
    instance._session_tasks = {}
    return instance


def _reaction_update(
    *, update_id=77, old=(), new=("👍",), message_id=9001,
    chat_id=16715013, chat_type="private", is_forum=False,
):
    def _reaction(emoji):
        return SimpleNamespace(emoji=emoji, custom_emoji_id=None)

    return SimpleNamespace(
        update_id=update_id,
        message_reaction=SimpleNamespace(
            chat=SimpleNamespace(
                id=chat_id, type=chat_type, title=None, full_name="Roz", is_forum=is_forum,
            ),
            user=SimpleNamespace(id=42, username="roz", full_name="Roz", is_bot=False),
            actor_chat=None,
            message_id=message_id,
            old_reaction=[_reaction(emoji) for emoji in old],
            new_reaction=[_reaction(emoji) for emoji in new],
            date=None,
        ),
    )


@pytest.mark.asyncio
async def test_reaction_becomes_agent_turn_with_exact_message_and_topic(reaction_adapter):
    reaction_context.record(
        "16715013", "9001", "Propostas: A e B", thread_id="2446110",
        is_own=True, topic="Securo", skill="securo",
    )
    captured = []

    async def capture(event):
        captured.append(event)

    reaction_adapter.handle_message = capture

    await reaction_adapter._handle_reaction_update(_reaction_update(), None)

    assert len(captured) == 1
    event = captured[0]
    assert event.text == "reaction:added:👍"
    assert event.reply_to_message_id == "9001"
    assert event.reply_to_text == "Propostas: A e B"
    assert event.reply_to_is_own_message is True
    assert event.source.chat_id == "16715013"
    assert event.source.thread_id == "2446110"
    assert event.source.user_id == "42"
    assert event.auto_skill == "securo"
    assert event.message_id == "reaction:77"
    assert event.platform_update_id == 77
    assert event.metadata == {}
    assert _native_metadata(event) == {}


@pytest.mark.asyncio
async def test_reaction_removal_is_forwarded_without_implying_undo(reaction_adapter):
    reaction_context.record(
        "16715013", "9001", "Uma proposta", thread_id="2446110", is_own=True,
    )
    captured = []

    async def capture(event):
        captured.append(event)

    reaction_adapter.handle_message = capture

    await reaction_adapter._handle_reaction_update(
        _reaction_update(update_id=78, old=("👍",), new=()), None,
    )

    assert len(captured) == 1
    assert captured[0].text == "reaction:removed:👍"
    assert captured[0].metadata == {}


@pytest.mark.asyncio
async def test_reaction_without_index_still_reaches_agent(reaction_adapter):
    captured = []

    async def capture(event):
        captured.append(event)

    reaction_adapter.handle_message = capture

    await reaction_adapter._handle_reaction_update(
        _reaction_update(update_id=79, message_id=9999, new=("🔥",)), None,
    )

    assert len(captured) == 1
    assert captured[0].text == "reaction:added:🔥"
    assert captured[0].reply_to_message_id == "9999"
    assert captured[0].reply_to_text is None


@pytest.mark.asyncio
async def test_reaction_store_lookup_failure_still_reaches_agent(reaction_adapter, monkeypatch):
    monkeypatch.setattr(
        reaction_context,
        "lookup_async",
        AsyncMock(side_effect=RuntimeError("store unavailable")),
    )
    reaction_adapter.handle_message = AsyncMock()

    await reaction_adapter._handle_reaction_update(_reaction_update(), None)

    reaction_adapter.handle_message.assert_awaited_once()
    call = reaction_adapter.handle_message.await_args
    assert call is not None
    event = call.args[0]
    assert event.text == "reaction:added:👍"
    assert event.reply_to_text is None


@pytest.mark.asyncio
async def test_forum_reaction_reuses_ordinary_group_topic_session(reaction_adapter):
    chat_id = "-100123"
    thread_id = "77"
    reaction_adapter.config.extra["group_topics"] = [{
        "chat_id": chat_id,
        "topics": [{"thread_id": thread_id, "name": "Ops", "skill": "homelab"}],
    }]
    reaction_context.record(
        chat_id, "9001", "Reiniciar serviço?", thread_id=thread_id, is_own=True,
    )
    captured = []

    async def capture(event):
        captured.append(event)

    reaction_adapter.handle_message = capture

    await reaction_adapter._handle_reaction_update(
        _reaction_update(chat_id=int(chat_id), chat_type="supergroup", is_forum=True), None,
    )

    assert len(captured) == 1
    reaction_source = captured[0].source
    ordinary_source = reaction_adapter.build_source(
        chat_id=chat_id,
        chat_type="group",
        user_id="42",
        thread_id=thread_id,
        chat_topic="Ops",
    )
    assert reaction_source.chat_type == "group"
    assert reaction_source.thread_id == thread_id
    assert captured[0].auto_skill == "homelab"
    assert reaction_adapter._source_session_key(reaction_source) == reaction_adapter._source_session_key(ordinary_source)


@pytest.mark.asyncio
async def test_reaction_fails_closed_when_actor_is_not_authorized(reaction_adapter):
    reaction_context.record(
        "16715013", "9001", "Faça algo sensível", thread_id="2446110", is_own=True,
    )
    reaction_adapter._authorization_check = lambda *args, **kwargs: False
    reaction_adapter.handle_message = AsyncMock()

    await reaction_adapter._handle_reaction_update(_reaction_update(), None)

    reaction_adapter.handle_message.assert_not_awaited()


@pytest.mark.asyncio
async def test_reaction_fails_closed_without_authorization_callback(reaction_adapter):
    reaction_adapter._authorization_check = None
    reaction_adapter.handle_message = AsyncMock()

    await reaction_adapter._handle_reaction_update(_reaction_update(), None)

    reaction_adapter.handle_message.assert_not_awaited()


@pytest.mark.asyncio
async def test_synthetic_reaction_turn_accepts_telegram_update_claim(reaction_adapter, monkeypatch):
    from gateway.platforms.base import BasePlatformAdapter
    from plugins.platforms.telegram.update_admission import _Claim

    # Hermes v0.23 added a required ``update`` field; older versions take only key and task
    claim_fields = _Claim.__dataclass_fields__ if hasattr(_Claim, "__dataclass_fields__") else {}
    extra = (MagicMock(spec=Update),) if "update" in claim_fields else ()
    claim = _Claim("123:77", asyncio.current_task(), *extra)
    reaction_adapter._update_admission = ContextVar("reaction_claim", default=claim)
    event = telegram_base.MessageEvent(
        text="reaction:added:👍",
        source=reaction_adapter.build_source(
            chat_id="16715013", chat_type="dm", user_id="42", thread_id="2446110",
        ),
        message_id="reaction:77",
    )
    monkeypatch.setattr(telegram_base, "apply_root_dm_topic_transfer", AsyncMock())
    parent_handle = AsyncMock()
    monkeypatch.setattr(BasePlatformAdapter, "handle_message", parent_handle)

    await GuestTelegramAdapter.handle_message(reaction_adapter, event)

    assert claim.accepted is True
    parent_handle.assert_awaited_once_with(event)


@pytest.mark.asyncio
async def test_reply_backfills_reaction_context_for_pre_activation_message(
    reaction_adapter, monkeypatch,
):
    reaction_adapter._bot = SimpleNamespace(id=777)
    event = telegram_base.MessageEvent(
        text="Reagi com joinha",
        source=reaction_adapter.build_source(
            chat_id="16715013",
            chat_type="dm",
            user_id="42",
            thread_id="2446110",
            chat_topic="Securo",
        ),
        message_id="3941",
        reply_to_message_id="3934",
        reply_to_text="Preview preparado no Securo",
        raw_message=SimpleNamespace(
            reply_to_message=SimpleNamespace(from_user=SimpleNamespace(id=777)),
        ),
        auto_skill="securo",
    )
    monkeypatch.setattr(telegram_base.TelegramAdapter, "handle_message", AsyncMock())

    await GuestTelegramAdapter.handle_message(reaction_adapter, event)

    indexed = reaction_context.lookup("16715013", "3934")
    assert indexed is not None
    assert indexed["text"] == "Preview preparado no Securo"
    assert indexed["thread_id"] == "2446110"
    assert indexed["is_own"] is True
    assert indexed["topic"] == "Securo"
    assert indexed["skill"] == "securo"


def test_reply_backfill_does_not_overwrite_existing_reaction_context():
    reaction_context.record(
        "16715013",
        "3934",
        "Preview completo",
        thread_id="topic-A",
        is_own=True,
        topic="Securo",
        skill="securo",
    )

    reaction_context.record_if_absent(
        "16715013",
        "3934",
        "Trecho parcial",
        thread_id="topic-B",
        is_own=False,
        topic="Outro",
        skill="homelab",
    )

    assert reaction_context.lookup("16715013", "3934") == {
        "text": "Preview completo",
        "thread_id": "topic-A",
        "is_own": True,
        "topic": "Securo",
        "skill": "securo",
        "ts": reaction_context.lookup("16715013", "3934")["ts"],
    }


@pytest.mark.asyncio
async def test_guest_events_are_not_written_to_reaction_context(reaction_adapter, monkeypatch):
    event = telegram_base.MessageEvent(
        text="guest prompt",
        source=reaction_adapter.build_source(
            chat_id="guest:query-1", chat_type="guest", user_id="42",
        ),
        message_id="9",
    )
    record = AsyncMock()
    monkeypatch.setattr(reaction_context, "record_async", record)
    monkeypatch.setattr(telegram_base.TelegramAdapter, "handle_message", AsyncMock())

    await GuestTelegramAdapter.handle_message(reaction_adapter, event)

    record.assert_not_awaited()


@pytest.mark.asyncio
async def test_inbound_index_failure_does_not_block_normal_ingress(reaction_adapter, monkeypatch):
    event = telegram_base.MessageEvent(
        text="normal",
        source=reaction_adapter.build_source(
            chat_id="16715013", chat_type="dm", user_id="42", thread_id="2446110",
        ),
        message_id="100",
    )
    monkeypatch.setattr(
        reaction_context,
        "record_async",
        AsyncMock(side_effect=RuntimeError("store unavailable")),
    )
    parent_handle = AsyncMock()
    monkeypatch.setattr(telegram_base.TelegramAdapter, "handle_message", parent_handle)

    await GuestTelegramAdapter.handle_message(reaction_adapter, event)

    parent_handle.assert_awaited_once_with(event)


@pytest.mark.asyncio
async def test_outbound_send_is_persisted_for_future_reaction(reaction_adapter, monkeypatch):
    result = SendResult(
        success=True,
        message_id="101",
        raw_response={"message_ids": ["101", "102"]},
    )
    monkeypatch.setattr(telegram_base.TelegramAdapter, "send", AsyncMock(return_value=result))

    await reaction_adapter.send(
        "16715013", "Relatório completo", metadata={"thread_id": "2446110"},
    )

    first = reaction_context.lookup("16715013", "101")
    second = reaction_context.lookup("16715013", "102")
    assert first["text"] == "Relatório completo"
    assert second["text"] == "Relatório completo"
    assert first["thread_id"] == "2446110"
    assert first["is_own"] is True


@pytest.mark.asyncio
async def test_outbound_index_failure_does_not_change_successful_delivery(reaction_adapter, monkeypatch):
    expected = SendResult(success=True, message_id="101")
    monkeypatch.setattr(telegram_base.TelegramAdapter, "send", AsyncMock(return_value=expected))
    monkeypatch.setattr(
        reaction_context,
        "record_async",
        AsyncMock(side_effect=RuntimeError("store unavailable")),
    )

    result = await reaction_adapter.send("16715013", "Entregue")

    assert result is expected


@pytest.mark.asyncio
async def test_guest_preview_answers_query_and_remembers_inline_message(adapter):
    chat_id = guest_chat_id("query-123")
    adapter._remember_guest_query(chat_id, "query-123")

    result = await adapter.send(chat_id, "partial", metadata={"expect_edits": True})

    assert result.success is True
    assert result.message_id == "guest-inline-1"
    assert adapter._guest_queries[chat_id].latest_content == "partial"
    assert adapter._guest_queries[chat_id].inline_message_id == "guest-inline-1"


@pytest.mark.asyncio
async def test_answer_attempt_guard_survives_query_state_eviction(adapter):
    adapter.MAX_RETAINED_QUERIES = 2
    query_id = "query-evicted-replay"
    chat_id = guest_chat_id(query_id)
    adapter._remember_guest_query(chat_id, query_id)

    first = await adapter.send(chat_id, "first", metadata={"expect_edits": True})
    for index in range(2):
        other_query_id = f"query-other-{index}"
        adapter._remember_guest_query(
            guest_chat_id(other_query_id),
            other_query_id,
        )

    assert chat_id not in adapter._guest_queries
    adapter._remember_guest_query(chat_id, query_id)
    replay = await adapter.send(chat_id, "replay", metadata={"expect_edits": True})

    assert first.success is True
    assert replay.success is False
    assert replay.retryable is False
    answer_calls = [
        call for call in adapter._bot._post.await_args_list
        if call.args[0] == "answerGuestQuery"
    ]
    assert len(answer_calls) == 1
    adapter._bot._post.assert_awaited_once()


@pytest.mark.asyncio
async def test_legitimate_short_final_is_not_mistaken_for_failed_edit_tail(adapter):
    chat_id = guest_chat_id("query-short-final")
    adapter._remember_guest_query(chat_id, "query-short-final")

    await adapter.send(chat_id, "Research answer", metadata={})
    await adapter.send(chat_id, "answer", metadata={"notify": True})

    assert adapter._guest_queries[chat_id].delivered_content == "answer"
    _, final_payload = adapter._bot._post.await_args.args
    assert final_payload["text"] == "answer"


@pytest.mark.asyncio
async def test_unmarked_first_commentary_is_replaced_by_marked_final_answer(adapter):
    chat_id = guest_chat_id("query-commentary")
    adapter._remember_guest_query(chat_id, "query-commentary")

    commentary = await adapter.send(chat_id, "Searching the web…", metadata={})
    final = await adapter.send(
        chat_id,
        "Guest Mode lets bots answer without joining the chat.",
        metadata={"notify": True},
    )

    assert commentary.message_id == "guest-inline-1"
    assert final.message_id == "guest-inline-1"
    assert [call.args[0] for call in adapter._bot._post.await_args_list] == [
        "answerGuestQuery",
        "editMessageText",
    ]
    assert adapter._guest_queries[chat_id].delivered_content == (
        "Guest Mode lets bots answer without joining the chat."
    )


@pytest.mark.asyncio
async def test_guest_preview_is_answered_then_final_edit_updates_same_message(adapter):
    chat_id = guest_chat_id("query-123")
    adapter._remember_guest_query(chat_id, "query-123")

    preview = await adapter.send(
        chat_id,
        "Searching the web…",
        metadata={"notify": True, "expect_edits": True},
    )
    final = await adapter.edit_message(
        chat_id,
        preview.message_id,
        "Guest Mode lets bots answer without joining the chat.",
        finalize=True,
    )

    assert preview.success is True
    assert preview.message_id == "guest-inline-1"
    assert final.success is True
    assert adapter._bot._post.await_count == 2
    answer_call, edit_call = adapter._bot._post.await_args_list
    assert answer_call.args[0] == "answerGuestQuery"
    assert edit_call.args == (
        "editMessageText",
        {
            "inline_message_id": "guest-inline-1",
            "text": "Guest Mode lets bots answer without joining the chat\\.",
            "parse_mode": telegram_base.ParseMode.MARKDOWN_V2,
        },
    )


@pytest.mark.asyncio
async def test_guest_final_edit_uses_telegram_markdown_v2(adapter, monkeypatch):
    chat_id = guest_chat_id("query-formatted-final")
    adapter._remember_guest_query(chat_id, "query-formatted-final")
    monkeypatch.setattr(
        adapter,
        "format_message",
        MagicMock(return_value="*Bold* and `code`"),
    )

    preview = await adapter.send(
        chat_id,
        "**Bold** and `code`",
        metadata={"expect_edits": True},
    )
    await adapter.edit_message(
        chat_id,
        preview.message_id,
        "**Bold** and `code`",
        finalize=True,
    )

    _, edit_payload = adapter._bot._post.await_args.args
    assert edit_payload == {
        "inline_message_id": "guest-inline-1",
        "text": "*Bold* and `code`",
        "parse_mode": telegram_base.ParseMode.MARKDOWN_V2,
    }


@pytest.mark.asyncio
async def test_guest_final_edit_upgrades_eligible_content_to_rich(adapter):
    chat_id = guest_chat_id("query-rich-final")
    adapter._remember_guest_query(chat_id, "query-rich-final")
    table = "| Name | Value |\n| --- | --- |\n" + "| guest | rich |\n" * 400

    preview = await adapter.send(chat_id, "Preview", metadata={"expect_edits": True})
    final = await adapter.edit_message(
        chat_id,
        preview.message_id,
        table,
        finalize=True,
        metadata={"is_turn_final": True},
    )
    repeated = await adapter.edit_message(
        chat_id,
        preview.message_id,
        table,
        finalize=True,
        metadata={"is_turn_final": True},
    )

    assert final.success is True
    assert repeated.success is True
    assert telegram_base.utf16_len(table) > adapter.MAX_MESSAGE_LENGTH
    assert adapter._bot._post.await_count == 1
    adapter._bot.do_api_request.assert_awaited_once_with(
        "editMessageText",
        api_kwargs={
            "inline_message_id": "guest-inline-1",
            "rich_message": adapter._rich_message_payload(table.strip()),
        },
    )


@pytest.mark.asyncio
async def test_duplicate_finalizes_without_turn_metadata_do_not_promote_rich(adapter):
    chat_id = guest_chat_id("query-duplicate-boundary")
    adapter._remember_guest_query(chat_id, "query-duplicate-boundary")
    table = "| Name | Value |\n| --- | --- |\n| guest | boundary |"

    preview = await adapter.send(chat_id, "Preview", metadata={"expect_edits": True})
    await adapter.edit_message(
        chat_id,
        preview.message_id,
        table,
        finalize=True,
    )
    await adapter.edit_message(
        chat_id,
        preview.message_id,
        table,
        finalize=True,
    )

    adapter._bot.do_api_request.assert_not_awaited()


@pytest.mark.asyncio
async def test_guest_rich_final_rejection_keeps_first_markdown_finalize(adapter):
    chat_id = guest_chat_id("query-rich-fallback")
    adapter._remember_guest_query(chat_id, "query-rich-fallback")
    table = "| Name | Value |\n| --- | --- |\n| guest | rich |"
    adapter._bot.do_api_request.side_effect = BadRequest("rich parser rejected payload")

    preview = await adapter.send(chat_id, "Preview", metadata={"expect_edits": True})
    final = await adapter.edit_message(
        chat_id,
        preview.message_id,
        table,
        finalize=True,
        metadata={"is_turn_final": True},
    )

    assert final.success is True
    adapter._bot.do_api_request.assert_awaited_once()
    assert adapter._bot._post.await_count == 2
    _, edit_call = adapter._bot._post.await_args_list
    assert edit_call.args[0] == "editMessageText"
    assert edit_call.args[1]["parse_mode"] == telegram_base.ParseMode.MARKDOWN_V2


@pytest.mark.asyncio
async def test_oversized_permanent_rich_rejection_is_not_retried(adapter):
    chat_id = guest_chat_id("query-rich-long-rejected")
    adapter._remember_guest_query(chat_id, "query-rich-long-rejected")
    table = "| Name | Value |\n| --- | --- |\n" + "| guest | rich |\n" * 500
    adapter._bot.do_api_request.side_effect = BadRequest("rich parser rejected payload")

    preview = await adapter.send(chat_id, "Preview", metadata={"expect_edits": True})
    results = await asyncio.gather(*(
        adapter.edit_message(
            chat_id,
            preview.message_id,
            table,
            finalize=True,
            metadata={"is_turn_final": True},
        )
        for _ in range(3)
    ))

    assert all(result.success for result in results)
    assert telegram_base.utf16_len(table) > adapter.MAX_MESSAGE_LENGTH
    assert adapter._bot.do_api_request.await_count == 1
    assert adapter._bot._post.await_count == 2


@pytest.mark.asyncio
async def test_guest_rich_final_transient_failure_does_not_legacy_edit(adapter):
    chat_id = guest_chat_id("query-rich-transient")
    adapter._remember_guest_query(chat_id, "query-rich-transient")
    table = "| Name | Value |\n| --- | --- |\n| guest | rich |"
    adapter._bot.do_api_request.side_effect = RuntimeError("connection reset")

    preview = await adapter.send(chat_id, "Preview", metadata={"expect_edits": True})
    with pytest.raises(GuestEditError, match="connection reset"):
        await adapter.edit_message(
            chat_id,
            preview.message_id,
            table,
            finalize=True,
            metadata={"is_turn_final": True},
        )

    assert adapter._bot._post.await_count == 1

    reconciled = await adapter.send(
        chat_id,
        table,
        metadata={"notify": True, "is_turn_final": True},
    )

    assert reconciled.success is True
    assert adapter._bot.do_api_request.await_count == 1
    assert adapter._bot._post.await_count == 1


@pytest.mark.asyncio
async def test_guest_cancelled_rich_edit_is_not_retried(adapter):
    chat_id = guest_chat_id("query-rich-cancelled")
    adapter._remember_guest_query(chat_id, "query-rich-cancelled")
    table = "| Name | Value |\n| --- | --- |\n| guest | rich |"
    adapter._bot.do_api_request.side_effect = asyncio.CancelledError

    preview = await adapter.send(chat_id, "Preview", metadata={"expect_edits": True})
    with pytest.raises(asyncio.CancelledError):
        await adapter.edit_message(
            chat_id,
            preview.message_id,
            table,
            finalize=True,
            metadata={"is_turn_final": True},
        )

    retried = await adapter.edit_message(
        chat_id,
        preview.message_id,
        table,
        finalize=True,
        metadata={"is_turn_final": True},
    )

    assert retried.success is True
    assert adapter._bot.do_api_request.await_count == 1


@pytest.mark.asyncio
async def test_guest_rich_not_modified_counts_as_finalized(adapter):
    chat_id = guest_chat_id("query-rich-not-modified")
    adapter._remember_guest_query(chat_id, "query-rich-not-modified")
    table = "| Name | Value |\n| --- | --- |\n| guest | rich |"
    adapter._bot.do_api_request.side_effect = BadRequest("Message is not modified")

    preview = await adapter.send(chat_id, "Preview", metadata={"expect_edits": True})
    result = await adapter.edit_message(
        chat_id,
        preview.message_id,
        table,
        finalize=True,
        metadata={"is_turn_final": True},
    )

    assert result.success is True
    assert adapter._bot.do_api_request.await_count == 1
    assert adapter._bot._post.await_count == 1
    state = adapter._guest_queries[chat_id]
    assert state.delivered_content == table
    assert state.delivered_finalized is True
    assert state.rich_edit_ambiguous is False


@pytest.mark.asyncio
async def test_eligible_first_guest_response_stays_within_legacy_limit(adapter):
    chat_id = guest_chat_id("query-rich-first-long")
    adapter._remember_guest_query(chat_id, "query-rich-first-long")
    table = "| Name | Value |\n| --- | --- |\n" + "| guest | rich |\n" * 400

    result = await adapter.send(chat_id, table, metadata={"notify": True})

    assert result.success is True
    adapter._bot.do_api_request.assert_not_awaited()
    _, answer_payload = adapter._bot._post.await_args.args
    initial_text = answer_payload["result"].input_message_content.message_text
    assert telegram_base.utf16_len(initial_text) <= adapter.MAX_MESSAGE_LENGTH


@pytest.mark.asyncio
async def test_guest_final_markdown_rejection_falls_back_to_plain_text(adapter):
    chat_id = guest_chat_id("query-format-fallback")
    adapter._remember_guest_query(chat_id, "query-format-fallback")
    adapter._bot._post.side_effect = [
        {"inline_message_id": "guest-inline-1"},
        BadRequest("can't parse entities"),
        True,
    ]

    preview = await adapter.send(
        chat_id,
        "Preview",
        metadata={"expect_edits": True},
    )
    final = await adapter.edit_message(
        chat_id,
        preview.message_id,
        "**Bold** final",
        finalize=True,
    )

    assert final.success is True
    assert adapter._bot._post.await_args.args == (
        "editMessageText",
        {
            "inline_message_id": "guest-inline-1",
            "text": "**Bold** final",
        },
    )


@pytest.mark.asyncio
async def test_unchanged_guest_final_treats_not_modified_as_success(adapter):
    chat_id = guest_chat_id("query-not-modified")
    adapter._remember_guest_query(chat_id, "query-not-modified")
    adapter._bot._post.side_effect = [
        {"inline_message_id": "guest-inline-1"},
        BadRequest("Message is not modified"),
    ]

    preview = await adapter.send(
        chat_id,
        "Already final",
        metadata={"expect_edits": True},
    )
    final = await adapter.edit_message(
        chat_id,
        preview.message_id,
        "Already final",
        finalize=True,
    )

    assert final.success is True
    assert adapter._bot._post.await_count == 2


@pytest.mark.asyncio
async def test_plain_fallback_marks_identical_guest_final_complete(adapter):
    chat_id = guest_chat_id("query-fallback-complete")
    adapter._remember_guest_query(chat_id, "query-fallback-complete")
    adapter._bot._post.side_effect = [
        {"inline_message_id": "guest-inline-1"},
        BadRequest("can't parse entities"),
        True,
    ]

    preview = await adapter.send(
        chat_id,
        "Preview",
        metadata={"expect_edits": True},
    )
    first_final = await adapter.edit_message(
        chat_id,
        preview.message_id,
        "**Bold** final",
        finalize=True,
    )
    repeated_final = await adapter.send(
        chat_id,
        "**Bold** final",
        metadata={"notify": True},
    )

    assert first_final.success is True
    assert repeated_final.success is True
    assert adapter._bot._post.await_count == 3


@pytest.mark.asyncio
async def test_guest_final_edit_is_first_delivery_when_no_preview_exists(adapter):
    chat_id = guest_chat_id("query-123")
    adapter._remember_guest_query(chat_id, "query-123")

    final = await adapter.edit_message(
        chat_id,
        chat_id,
        "actual final answer",
        finalize=True,
    )

    assert final.success is True
    adapter._bot._post.assert_awaited_once()
    method, data = adapter._bot._post.await_args.args
    assert method == "answerGuestQuery"
    assert data["guest_query_id"] == "query-123"
    assert data["result"].input_message_content.message_text == "actual final answer"


@pytest.mark.asyncio
async def test_transformed_final_edit_cannot_suppress_turn_final_send(adapter):
    chat_id = guest_chat_id("query-transformed")
    adapter._remember_guest_query(chat_id, "query-transformed")

    await adapter.send(
        chat_id,
        "streamed original",
        metadata={"expect_edits": True},
    )
    await adapter.edit_message(
        chat_id,
        "guest-inline-1",
        "streamed original",
        finalize=True,
    )
    await adapter.edit_message(
        chat_id,
        "guest-inline-1",
        "transformed final",
        finalize=True,
    )

    result = await adapter.send(
        chat_id,
        "transformed final",
        metadata={"notify": True},
    )

    assert result.success is True
    assert adapter._bot._post.await_count == 3
    answer_call, _, edit_call = adapter._bot._post.await_args_list
    assert answer_call.args[0] == "answerGuestQuery"
    assert edit_call.args == (
        "editMessageText",
        {
            "inline_message_id": "guest-inline-1",
            "text": "transformed final",
            "parse_mode": telegram_base.ParseMode.MARKDOWN_V2,
        },
    )


@pytest.mark.asyncio
async def test_post_tool_segment_edits_the_existing_guest_response(adapter):
    chat_id = guest_chat_id("query-segment")
    adapter._remember_guest_query(chat_id, "query-segment")

    preview = await adapter.send(
        chat_id,
        "pre-tool preamble",
        metadata={"notify": True, "expect_edits": True},
    )

    assert preview.success is True
    assert preview.message_id == "guest-inline-1"

    final = await adapter.send(
        chat_id,
        "post-tool final answer",
        metadata={"notify": True},
    )

    assert final.success is True
    assert adapter._bot._post.await_count == 2
    answer_call, edit_call = adapter._bot._post.await_args_list
    assert answer_call.args[0] == "answerGuestQuery"
    assert edit_call.args == (
        "editMessageText",
        {
            "inline_message_id": "guest-inline-1",
            "text": "post\\-tool final answer",
            "parse_mode": telegram_base.ParseMode.MARKDOWN_V2,
        },
    )


@pytest.mark.asyncio
async def test_concurrent_final_sends_call_answer_guest_query_once(adapter):
    chat_id = guest_chat_id("query-race")
    adapter._remember_guest_query(chat_id, "query-race")

    results = await asyncio.gather(
        adapter.send(chat_id, "first", metadata={"notify": True}),
        adapter.send(chat_id, "second", metadata={"notify": True}),
    )

    assert all(result.success for result in results)
    methods = [call.args[0] for call in adapter._bot._post.await_args_list]
    assert methods.count("answerGuestQuery") == 1
    assert methods.count("editMessageText") == 1


@pytest.mark.asyncio
async def test_guest_final_send_answers_query_without_streaming(adapter):
    chat_id = guest_chat_id("query-456")
    adapter._remember_guest_query(chat_id, "query-456")

    result = await adapter.send(chat_id, "plain final", metadata={"notify": True})

    assert result.success is True
    adapter._bot._post.assert_awaited_once()
    _, data = adapter._bot._post.await_args.args
    assert data["guest_query_id"] == "query-456"
    assert data["result"].input_message_content.message_text == "plain final"


@pytest.mark.asyncio
async def test_failed_guest_edit_can_retry_without_losing_final_content(adapter):
    chat_id = guest_chat_id("query-retry")
    adapter._remember_guest_query(chat_id, "query-retry")
    adapter._bot._post.side_effect = [
        {"inline_message_id": "guest-inline-1"},
        RuntimeError("temporary edit failure"),
        True,
    ]

    await adapter.send(chat_id, "Searching…", metadata={"expect_edits": True})
    with pytest.raises(GuestEditError):
        await adapter.edit_message(
            chat_id,
            "guest-inline-1",
            "Final answer",
            finalize=True,
        )
    retried = await adapter.send(
        chat_id,
        "answer",
        metadata={"notify": True},
    )

    assert retried.success is True
    assert adapter._guest_queries[chat_id].delivered_content == "Final answer"
    assert [call.args[0] for call in adapter._bot._post.await_args_list] == [
        "answerGuestQuery",
        "editMessageText",
        "editMessageText",
    ]


@pytest.mark.asyncio
async def test_cancelled_concurrent_edit_cannot_corrupt_pending_full_retry(adapter):
    chat_id = guest_chat_id("query-concurrent-cancel")
    adapter._remember_guest_query(chat_id, "query-concurrent-cancel")
    edit_started = asyncio.Event()
    release_edit = asyncio.Event()
    calls = 0

    async def post(method, data):
        nonlocal calls
        calls += 1
        if calls == 1:
            return {"inline_message_id": "guest-inline-1"}
        if calls == 2:
            edit_started.set()
            await release_edit.wait()
            raise RuntimeError("temporary edit failure")
        return True

    adapter._bot._post.side_effect = post
    await adapter.send(chat_id, "Prefix", metadata={"expect_edits": True})

    failing = asyncio.create_task(
        adapter.edit_message(
            chat_id,
            "guest-inline-1",
            "Prefix and tail",
            finalize=True,
        )
    )
    await edit_started.wait()
    cancelled = asyncio.create_task(
        adapter.edit_message(
            chat_id,
            "guest-inline-1",
            "Cancelled replacement",
            finalize=True,
        )
    )
    await asyncio.sleep(0)
    cancelled.cancel()
    with pytest.raises(asyncio.CancelledError):
        await cancelled

    release_edit.set()
    with pytest.raises(GuestEditError):
        await failing

    retried = await adapter.send(
        chat_id,
        "and tail",
        metadata={"notify": True},
    )

    assert retried.success is True
    assert adapter._guest_queries[chat_id].delivered_content == "Prefix and tail"
    _, final_payload = adapter._bot._post.await_args.args
    assert final_payload["text"] == "Prefix and tail"


@pytest.mark.asyncio
async def test_answer_guest_query_transport_failure_is_never_retried(adapter):
    chat_id = guest_chat_id("query-answer-timeout")
    adapter._remember_guest_query(chat_id, "query-answer-timeout")
    adapter._bot._post.side_effect = RuntimeError("Timed out")

    first = await adapter.send(chat_id, "Answer", metadata={"notify": True})
    second = await adapter.send(chat_id, "Answer", metadata={"notify": True})

    assert first.success is False
    assert first.retryable is False
    assert second.success is False
    assert second.retryable is False
    adapter._bot._post.assert_awaited_once()


def test_guest_stream_limit_prevents_stream_consumer_chunk_replacement(
    adapter, monkeypatch
):
    parent_limit = MagicMock(return_value=4096)
    monkeypatch.setattr(
        telegram_base.TelegramAdapter,
        "max_message_length_for_chat",
        parent_limit,
    )

    assert adapter.max_message_length_for_chat("guest:query-long") > 1_000_000
    assert adapter.max_message_length_for_chat("16715013") == 4096
    parent_limit.assert_called_once_with("16715013")


@pytest.mark.asyncio
async def test_stream_consumer_edit_failure_retries_complete_replacement(adapter):
    chat_id = guest_chat_id("query-stream-fallback")
    adapter._remember_guest_query(chat_id, "query-stream-fallback")
    adapter._bot._post.side_effect = [
        {"inline_message_id": "guest-inline-1"},
        RuntimeError("temporary edit failure"),
        True,
    ]
    consumer = GatewayStreamConsumer(
        adapter,
        chat_id,
        StreamConsumerConfig(cursor="", transport="edit"),
    )

    assert await consumer._send_or_edit("Prefix") is True
    assert not await consumer._send_or_edit("Prefix and tail")
    assert consumer._fallback_final_send is False

    retried = await adapter.send(
        chat_id,
        "and tail",
        metadata={"notify": True},
    )

    assert retried.success is True
    assert adapter._guest_queries[chat_id].delivered_content == "Prefix and tail"
    _, final_payload = adapter._bot._post.await_args.args
    assert final_payload["text"] == "Prefix and tail"


@pytest.mark.asyncio
async def test_stream_consumer_propagates_turn_final_metadata_for_rich_upgrade(adapter):
    chat_id = guest_chat_id("query-rich-boundary")
    adapter._remember_guest_query(chat_id, "query-rich-boundary")
    pre_tool = "| Step | State |\n| --- | --- |\n| lookup | pending |"
    final = "| Step | State |\n| --- | --- |\n| lookup | complete |"
    consumer = GatewayStreamConsumer(
        adapter,
        chat_id,
        StreamConsumerConfig(cursor="", transport="edit", edit_interval=0.01),
    )
    edit_spy = AsyncMock(wraps=adapter.edit_message)
    adapter.edit_message = edit_spy

    run_task = asyncio.create_task(consumer.run())
    for _ in range(3):
        consumer.on_delta(pre_tool)
        consumer.on_segment_break()
        await asyncio.sleep(0.15)

    adapter._bot.do_api_request.assert_not_awaited()

    consumer.on_delta(final)
    consumer.finish()
    await asyncio.wait_for(run_task, timeout=2)

    last_edit = edit_spy.await_args_list[-1].kwargs
    assert last_edit["finalize"] is True
    assert last_edit["metadata"]["is_turn_final"] is True
    assert adapter._rich_eligible(final) is True
    adapter._bot.do_api_request.assert_awaited_once_with(
        "editMessageText",
        api_kwargs={
            "inline_message_id": "guest-inline-1",
            "rich_message": adapter._rich_message_payload(final),
        },
    )
    assert adapter._guest_queries[chat_id].delivered_content == final


@pytest.mark.asyncio
async def test_turn_final_compat_patch_leaves_normal_consumer_metadata_unchanged():
    normal_adapter = SimpleNamespace(
        edit_message=AsyncMock(return_value=SendResult(success=True)),
    )
    metadata = {"expect_edits": True}
    consumer = GatewayStreamConsumer(
        normal_adapter,
        "16715013",
        StreamConsumerConfig(cursor="", transport="edit"),
        metadata=metadata,
    )

    result = await consumer._edit_message(
        message_id="normal-message",
        content="Normal Telegram",
        finalize=True,
    )

    assert result.success is True
    normal_adapter.edit_message.assert_awaited_once_with(
        chat_id="16715013",
        message_id="normal-message",
        content="Normal Telegram",
        finalize=True,
        metadata=metadata,
    )


@pytest.mark.asyncio
async def test_missing_inline_message_id_raises_instead_of_claiming_edit_delivery(adapter):
    chat_id = guest_chat_id("query-missing-inline")
    adapter._remember_guest_query(chat_id, "query-missing-inline")
    adapter._bot._post.return_value = {}

    initial = await adapter.send(chat_id, "Preview", metadata={"expect_edits": True})

    assert initial.success is True
    with pytest.raises(GuestEditError):
        await adapter.edit_message(
            chat_id,
            chat_id,
            "Final answer",
            finalize=True,
        )
    adapter._bot._post.assert_awaited_once()


@pytest.mark.asyncio
async def test_transformed_edit_failure_raises_for_gateway_reconciliation(adapter):
    chat_id = guest_chat_id("query-transformed-failure")
    adapter._remember_guest_query(chat_id, "query-transformed-failure")
    adapter._bot._post.side_effect = [
        {"inline_message_id": "guest-inline-1"},
        RuntimeError("temporary edit failure"),
    ]

    await adapter.send(chat_id, "Preview", metadata={"expect_edits": True})

    with pytest.raises(GuestEditError):
        await adapter.edit_message(
            chat_id,
            "guest-inline-1",
            "Plugin-transformed final",
            finalize=True,
        )

    assert adapter._guest_queries[chat_id].delivered_content == "Preview"
    assert adapter._guest_queries[chat_id].latest_content == "Plugin-transformed final"


@pytest.mark.asyncio
async def test_unmarked_auxiliary_queued_during_initial_answer_is_suppressed(adapter):
    chat_id = guest_chat_id("query-inflight-footer")
    adapter._remember_guest_query(chat_id, "query-inflight-footer")
    answer_started = asyncio.Event()
    release_answer = asyncio.Event()

    async def post(method, data):
        answer_started.set()
        await release_answer.wait()
        return {"inline_message_id": "guest-inline-1"}

    adapter._bot._post.side_effect = post
    initial = asyncio.create_task(adapter.send(chat_id, "Initial commentary", metadata={}))
    await answer_started.wait()
    auxiliary = asyncio.create_task(adapter.send(chat_id, "Model: gpt-test", metadata={}))
    await asyncio.sleep(0)
    release_answer.set()

    initial_result, auxiliary_result = await asyncio.gather(initial, auxiliary)

    assert initial_result.success is True
    assert auxiliary_result.success is True
    assert adapter._guest_queries[chat_id].delivered_content == "Initial commentary"
    assert adapter._guest_queries[chat_id].latest_content == "Initial commentary"
    adapter._bot._post.assert_awaited_once()


@pytest.mark.asyncio
async def test_auxiliary_send_cannot_replace_completed_guest_answer(adapter):
    chat_id = guest_chat_id("query-footer")
    adapter._remember_guest_query(chat_id, "query-footer")

    await adapter.send(chat_id, "Final answer", metadata={"notify": True})
    footer = await adapter.send(chat_id, "Model: gpt-test", metadata={})

    assert footer.success is True
    assert footer.message_id == "guest-inline-1"
    assert adapter._guest_queries[chat_id].delivered_content == "Final answer"
    assert adapter._guest_queries[chat_id].latest_content == "Final answer"
    adapter._bot._post.assert_awaited_once()


@pytest.mark.asyncio
async def test_guest_status_updates_never_consume_or_replace_guest_response(adapter):
    chat_id = guest_chat_id("query-status")
    adapter._remember_guest_query(chat_id, "query-status")

    first = await adapter.send_or_update_status(chat_id, "tool", "Searching…")
    second = await adapter.send_or_update_status(chat_id, "tool", "Search complete")

    assert first.success is True
    assert second.success is True
    assert first.message_id is None
    assert second.message_id is None
    assert adapter._guest_queries[chat_id].latest_content == ""
    adapter._bot._post.assert_not_awaited()


@pytest.mark.asyncio
async def test_guest_typing_is_a_noop(adapter):
    chat_id = guest_chat_id("query-123")

    assert await adapter.send_typing(chat_id) is None
    adapter._bot._post.assert_not_awaited()


def test_ptb_exposes_guest_message_update_type():
    assert "guest_message" in Update.ALL_TYPES


def test_register_uses_native_platform_handler_extension():
    ctx = MagicMock()

    register(ctx)

    ctx.register_platform_handler.assert_called_once()
    platform, factory = ctx.register_platform_handler.call_args.args
    assert platform == "telegram"
    assert callable(factory)
    ctx.register_platform.assert_called_once()
    platform_kwargs = ctx.register_platform.call_args.kwargs
    assert platform_kwargs["name"] == "telegram"
    assert platform_kwargs["adapter_factory"] is _build_adapter
    assert platform_kwargs["env_overrides"]
    assert platform_kwargs["env_enable_credentials"] == ("TELEGRAM_BOT_TOKEN",)
    assert callable(platform_kwargs["standalone_sender_fn"])


def test_native_factory_does_not_mutate_ptb_update_types(adapter):
    app = MagicMock()
    adapter._guest_handler_apps = set()
    original_update_types = Update.ALL_TYPES
    ctx = MagicMock()
    register(ctx)
    _, factory = ctx.register_platform_handler.call_args.args

    factory(app, adapter)

    assert Update.ALL_TYPES is original_update_types


def test_native_factory_rejects_ptb_without_guest_update(adapter, monkeypatch):
    app = MagicMock()
    adapter._guest_handler_apps = set()
    monkeypatch.setattr(Update, "ALL_TYPES", ["message", "callback_query"])
    ctx = MagicMock()
    register(ctx)
    _, factory = ctx.register_platform_handler.call_args.args

    factory(app, adapter)

    app.add_handler.assert_not_called()


def test_core_registration_rejects_ptb_without_guest_update(adapter, monkeypatch):
    app = MagicMock()
    adapter._guest_handler_apps = set()
    monkeypatch.setattr(Update, "ALL_TYPES", ["message", "callback_query"])
    core_register = MagicMock()
    monkeypatch.setattr(telegram_base.TelegramAdapter, "_register_handlers", core_register)

    adapter._register_handlers(app)

    app.add_handler.assert_not_called()
    core_register.assert_called_once_with(app)


def test_native_factory_is_idempotent_for_same_application(adapter):
    calls = []
    app = SimpleNamespace(add_handler=lambda *args, **kwargs: calls.append((args, kwargs)))
    adapter._guest_handler_apps = set()
    ctx = MagicMock()
    register(ctx)
    _, factory = ctx.register_platform_handler.call_args.args

    factory(app, adapter)
    factory(app, adapter)

    assert len(calls) == 1


def test_core_platform_hook_wires_guest_handler(adapter):
    manager = PluginManager()
    context = PluginContext(
        manifest=PluginManifest(
            name="telegram-guest",
            version="1.0.0",
            description="test",
        ),
        manager=manager,
    )
    context.register_platform_handler("telegram", _wire_guest_handler)
    app = MagicMock()
    adapter.platform = SimpleNamespace(value="telegram")
    adapter._guest_handler_apps = set()

    with patch("hermes_cli.plugins.get_plugin_manager", return_value=manager):
        adapter._wire_plugin_handlers(app)

    app.add_handler.assert_called_once()
    assert app.add_handler.call_args.kwargs["group"] == -100


def test_guest_allowlist_supports_wildcard():
    config = SimpleNamespace(
        extra={"allow_from": ["*"]},
        home_channel=None,
    )

    assert GuestTelegramAdapter._configured_guest_user_ids(config) == {"*"}


def test_guest_authorization_uses_gateway_pairing_policy(adapter):
    calls = []
    adapter.config = SimpleNamespace(extra={}, home_channel=None)
    adapter._authorization_check = (
        lambda user_id, chat_type, chat_id: calls.append(
            (user_id, chat_type, chat_id)
        )
        or True
    )
    message = SimpleNamespace(
        from_user=SimpleNamespace(id=42, username="roz", full_name="Roz")
    )

    assert adapter._guest_caller_authorized(message) is True
    assert calls == [("42", "dm", "42")]


def test_guest_group_allowlist_authorizes_any_user_in_host_group(adapter):
    calls = []
    adapter.config = SimpleNamespace(
        extra={"guest_group_allow_from": ["-1009999999999"]},
        home_channel=None,
    )
    adapter._authorization_check = lambda *args: calls.append(args) or False
    message = SimpleNamespace(
        from_user=SimpleNamespace(id=42),
        chat=SimpleNamespace(id=-1009999999999, type="supergroup"),
    )

    assert adapter._guest_caller_authorized(message) is True
    assert calls == []


def test_guest_group_allowlist_does_not_bypass_user_policy_in_private_chat(adapter):
    calls = []
    adapter.config = SimpleNamespace(
        extra={"guest_group_allow_from": ["*"]},
        home_channel=None,
    )
    adapter._authorization_check = lambda *args: calls.append(args) or False
    message = SimpleNamespace(
        from_user=SimpleNamespace(id=42),
        chat=SimpleNamespace(id=42, type="private"),
    )

    assert adapter._guest_caller_authorized(message) is False
    assert calls == [("42", "dm", "42")]


def test_nonmatching_guest_group_falls_back_to_user_policy(adapter):
    calls = []
    adapter.config = SimpleNamespace(
        extra={"guest_group_allow_from": ["-1009999999999"]},
        home_channel=None,
    )
    adapter._authorization_check = lambda *args: calls.append(args) or True
    message = SimpleNamespace(
        from_user=SimpleNamespace(id=42),
        chat=SimpleNamespace(id=-1001111111111, type="group"),
    )

    assert adapter._guest_caller_authorized(message) is True
    assert calls == [("42", "dm", "42")]


def test_guest_authorization_prefers_sender_chat_over_telegram_fake_user(adapter):
    adapter.config = SimpleNamespace(
        extra={"group_allow_from": ["-1002069097091"]},
        home_channel=None,
    )
    adapter._authorization_check = lambda *args: False
    message = SimpleNamespace(
        from_user=SimpleNamespace(id=136817688, is_bot=True),
        sender_chat=SimpleNamespace(id=-1002069097091, title="Roz's channel"),
        chat=SimpleNamespace(id=-1009999999999, type="supergroup"),
    )

    assert adapter._guest_caller_authorized(message) is True


def test_sender_chat_without_group_allowlist_uses_global_allowlist(adapter):
    calls = []
    adapter.config = SimpleNamespace(
        extra={"allow_from": ["-1002069097091"]},
        home_channel=None,
    )
    adapter._authorization_check = lambda *args: calls.append(args) or False
    message = SimpleNamespace(
        from_user=SimpleNamespace(id=136817688, is_bot=True),
        sender_chat=SimpleNamespace(id=-1002069097091, title="Roz's channel"),
        chat=SimpleNamespace(id=-1009999999999, type="supergroup"),
    )

    assert adapter._guest_caller_authorized(message) is True
    assert calls == []


def test_explicit_guest_allowlist_remains_authoritative(adapter, monkeypatch):
    adapter.config = SimpleNamespace(extra={"allow_from": ["7"]}, home_channel=None)
    adapter._authorization_check = lambda *args: True
    monkeypatch.setenv("TELEGRAM_ALLOWED_USERS", "42")
    message = SimpleNamespace(from_user=SimpleNamespace(id=42))

    assert adapter._guest_caller_authorized(message) is False


def test_guest_authorization_without_central_policy_fails_closed(adapter, monkeypatch):
    adapter.config = SimpleNamespace(extra={}, home_channel=None)
    adapter._authorization_check = None
    monkeypatch.setenv("TELEGRAM_ALLOWED_USERS", "42")
    monkeypatch.setenv("TELEGRAM_ALLOW_ALL_USERS", "true")
    message = SimpleNamespace(from_user=SimpleNamespace(id=42))

    assert adapter._guest_caller_authorized(message) is False


def test_guest_authorization_failure_denies_instead_of_using_environment(adapter, monkeypatch):
    adapter.config = SimpleNamespace(extra={}, home_channel=None)
    adapter._authorization_check = lambda *args: (_ for _ in ()).throw(
        RuntimeError("authorization backend unavailable")
    )
    monkeypatch.setenv("TELEGRAM_ALLOWED_USERS", "42")
    message = SimpleNamespace(from_user=SimpleNamespace(id=42))

    assert adapter._guest_caller_authorized(message) is False


def test_native_factory_owns_initial_guest_handler_registration(adapter):
    calls = []
    app = SimpleNamespace(add_handler=lambda *args, **kwargs: calls.append((args, kwargs)))
    adapter._guest_handler_apps = set()

    adapter._app = app
    assert calls == []

    ctx = MagicMock()
    register(ctx)
    _, factory = ctx.register_platform_handler.call_args.args
    factory(app, adapter)

    assert len(calls) == 1
    assert calls[0][1]["group"] == -100


def test_core_handler_rebuild_restores_guest_and_reaction_handlers(adapter, monkeypatch):
    app = MagicMock()
    adapter._guest_handler_apps = set()
    adapter._reaction_handler_apps = set()
    core_register = MagicMock()
    monkeypatch.setattr(telegram_base.TelegramAdapter, "_register_handlers", core_register)

    adapter._register_handlers(app)

    assert app.add_handler.call_count == 2
    assert [call.kwargs["group"] for call in app.add_handler.call_args_list] == [-100, -90]
    core_register.assert_called_once_with(app)


def test_guest_handler_installation_is_fail_closed(adapter):
    broken_app = SimpleNamespace(add_handler=lambda *args, **kwargs: (_ for _ in ()).throw(RuntimeError("boom")))

    assert adapter._ensure_guest_handler(broken_app) is False


@pytest.mark.asyncio
async def test_guest_update_is_dispatched_on_synthetic_chat(adapter, monkeypatch):
    adapter.config = SimpleNamespace(extra={"allow_from": ["42"]})
    adapter._build_message_event = lambda message, message_type, update_id=None: SimpleNamespace(
        source=SimpleNamespace(chat_id="999", chat_type="group"),
        raw_message=message,
        text=message.text,
    )
    adapter.handle_message = AsyncMock()
    update = SimpleNamespace(
        update_id=77,
        api_kwargs={
            "guest_message": {
                "message_id": 9,
                "date": 0,
                "chat": {"id": 999, "type": "group", "title": "Guest group"},
                "from": {"id": 42, "is_bot": False, "first_name": "Roz"},
                "text": "@aster oi",
                "guest_query_id": "query-77",
            }
        },
    )

    await adapter._handle_guest_update(update, None)

    adapter.handle_message.assert_awaited_once()
    event = adapter.handle_message.await_args.args[0]
    assert event.source.chat_id == "guest:query-77"
    assert event.source.chat_type == "guest"
    assert event.text == "@aster oi"
    assert adapter._guest_queries["guest:query-77"].query_id == "query-77"


@pytest.mark.asyncio
async def test_guest_update_publishes_thinking_then_first_token_replaces_it(adapter):
    adapter.config = SimpleNamespace(extra={"allow_from": ["42"]})
    adapter._build_message_event = lambda message, message_type, update_id=None: SimpleNamespace(
        source=SimpleNamespace(chat_id="999", chat_type="group"),
        raw_message=message,
        text=message.text,
    )

    async def handle_message(event):
        answer_call = adapter._bot._post.await_args_list[0]
        assert answer_call.args[0] == "answerGuestQuery"
        thinking_result = answer_call.args[1]["result"]
        thinking_content = thinking_result.input_message_content
        assert thinking_content.message_text == "✨ Thinking"
        assert len(thinking_content.entities) == 1
        emoji_entity = thinking_content.entities[0]
        assert emoji_entity.type == "custom_emoji"
        assert emoji_entity.offset == 0
        assert emoji_entity.length == 1
        assert emoji_entity.custom_emoji_id == "5463297803235113601"
        await adapter.send(
            event.source.chat_id,
            "O",
            metadata={},
        )

    adapter.handle_message = handle_message
    update = SimpleNamespace(
        update_id=78,
        api_kwargs={
            "guest_message": {
                "message_id": 10,
                "date": 0,
                "chat": {"id": 999, "type": "group", "title": "Guest group"},
                "from": {"id": 42, "is_bot": False, "first_name": "Roz"},
                "text": "@aster oi",
                "guest_query_id": "query-78",
            }
        },
    )

    await adapter._handle_guest_update(update, None)

    assert [call.args[0] for call in adapter._bot._post.await_args_list] == [
        "answerGuestQuery",
        "editMessageText",
    ]
    edit_payload = adapter._bot._post.await_args_list[1].args[1]
    assert edit_payload["text"] == "O"
    assert adapter._guest_queries["guest:query-78"].delivered_content == "O"


@pytest.mark.asyncio
async def test_duplicate_guest_update_does_not_restore_thinking_or_redispatch(adapter):
    adapter.config = SimpleNamespace(extra={"allow_from": ["42"]})
    adapter._build_message_event = lambda message, message_type, update_id=None: SimpleNamespace(
        source=SimpleNamespace(chat_id="999", chat_type="group"),
        raw_message=message,
        text=message.text,
    )
    dispatches = 0

    async def handle_message(event):
        nonlocal dispatches
        dispatches += 1
        await adapter.send(
            event.source.chat_id,
            "Resposta final",
            metadata={"expect_edits": True},
        )

    adapter.handle_message = handle_message
    raw_guest = {
        "message_id": 11,
        "date": 0,
        "chat": {"id": 999, "type": "group", "title": "Guest group"},
        "from": {"id": 42, "is_bot": False, "first_name": "Roz"},
        "text": "@aster oi",
        "guest_query_id": "query-duplicate",
    }

    await adapter._handle_guest_update(
        SimpleNamespace(update_id=79, api_kwargs={"guest_message": raw_guest}),
        None,
    )
    await adapter._handle_guest_update(
        SimpleNamespace(update_id=80, api_kwargs={"guest_message": raw_guest}),
        None,
    )

    assert dispatches == 1
    assert [call.args[0] for call in adapter._bot._post.await_args_list] == [
        "answerGuestQuery",
        "editMessageText",
    ]
    assert adapter._guest_queries["guest:query-duplicate"].delivered_content == (
        "Resposta final"
    )


@pytest.mark.asyncio
async def test_native_ptb_guest_update_is_dispatched_and_stops_normal_handlers(adapter):
    adapter.config = SimpleNamespace(extra={"allow_from": ["42"]})
    adapter._build_message_event = lambda message, message_type, update_id=None: SimpleNamespace(
        source=SimpleNamespace(chat_id="999", chat_type="group"),
        raw_message=message,
        text=message.text,
    )
    adapter.handle_message = AsyncMock()
    update = Update.de_json(
        {
            "update_id": 81,
            "guest_message": {
                "message_id": 13,
                "date": 0,
                "chat": {"id": 999, "type": "group", "title": "Guest group"},
                "from": {"id": 42, "is_bot": False, "first_name": "Roz"},
                "text": "@aster ping",
                "guest_query_id": "query-81",
            },
        }
    )

    with pytest.raises(ApplicationHandlerStop):
        await adapter._handle_guest_update_and_stop(update, None)

    adapter.handle_message.assert_awaited_once()
    event = adapter.handle_message.await_args.args[0]
    assert event.source.chat_id == "guest:query-81"
    assert adapter._guest_queries["guest:query-81"].query_id == "query-81"


@pytest.mark.asyncio
async def test_guest_update_includes_replied_voice_for_transcription(adapter, monkeypatch):
    adapter.config = SimpleNamespace(extra={"allow_from": ["42"]})
    adapter._build_message_event = lambda message, message_type, update_id=None: SimpleNamespace(
        source=SimpleNamespace(chat_id="999", chat_type="group"),
        raw_message=message,
        text=message.text,
        message_type=message_type,
        media_urls=[],
        media_types=[],
    )
    adapter.handle_message = AsyncMock()
    adapter._bot.get_file = AsyncMock(
        return_value=SimpleNamespace(
            download_as_bytearray=AsyncMock(return_value=bytearray(b"OggSvoice"))
        )
    )
    cache_media = MagicMock(
        return_value=SimpleNamespace(
            path="/tmp/guest-reply.ogg",
            media_type="audio/ogg",
            kind="audio",
            display_name="voice.ogg",
        )
    )
    monkeypatch.setattr("gateway.platforms.base.cache_media_bytes", cache_media)
    update = SimpleNamespace(
        update_id=79,
        api_kwargs={
            "guest_message": {
                "message_id": 11,
                "date": 0,
                "chat": {"id": 999, "type": "group", "title": "Guest group"},
                "from": {"id": 42, "is_bot": False, "first_name": "Roz"},
                "text": "@aster ouve isso",
                "guest_query_id": "query-79",
                "reply_to_message": {
                    "message_id": 10,
                    "date": 0,
                    "chat": {"id": 999, "type": "group", "title": "Guest group"},
                    "from": {"id": 42, "is_bot": False, "first_name": "Roz"},
                    "voice": {
                        "file_id": "voice-file-id",
                        "file_unique_id": "voice-unique-id",
                        "duration": 3,
                        "file_size": 9,
                    },
                },
            }
        },
    )

    await adapter._handle_guest_update(update, None)

    event = adapter.handle_message.await_args.args[0]
    assert event.message_type == telegram_base.MessageType.VOICE
    assert event.media_urls == ["/tmp/guest-reply.ogg"]
    assert event.media_types == ["audio/ogg"]
    assert adapter._bot.get_file.await_args.kwargs["file_id"] == "voice-file-id"
    cache_media.assert_called_once_with(
        b"OggSvoice",
        filename="voice.ogg",
        mime_type="audio/ogg",
        default_kind="audio",
    )


@pytest.mark.asyncio
async def test_guest_update_accepts_direct_voice_with_caption(adapter, monkeypatch):
    adapter.config = SimpleNamespace(extra={"allow_from": ["42"]})
    adapter._build_message_event = lambda message, message_type, update_id=None: SimpleNamespace(
        source=SimpleNamespace(chat_id="999", chat_type="group"),
        raw_message=message,
        text=message.text or "",
        message_type=message_type,
        media_urls=[],
        media_types=[],
    )
    adapter.handle_message = AsyncMock()
    adapter._bot.get_file = AsyncMock(
        return_value=SimpleNamespace(
            download_as_bytearray=AsyncMock(return_value=bytearray(b"OggSdirect")),
            file_path="voice.ogg",
        )
    )
    cache_media = MagicMock(
        return_value=SimpleNamespace(
            path="/tmp/guest-direct.ogg",
            media_type="audio/ogg",
            kind="audio",
            display_name="voice.ogg",
            context_note=lambda: "[Audio saved]",
        )
    )
    monkeypatch.setattr("gateway.platforms.base.cache_media_bytes", cache_media)
    update = SimpleNamespace(
        update_id=80,
        api_kwargs={
            "guest_message": {
                "message_id": 12,
                "date": 0,
                "chat": {"id": 999, "type": "group", "title": "Guest group"},
                "from": {"id": 42, "is_bot": False, "first_name": "Roz"},
                "caption": "@aster ouve isso",
                "guest_query_id": "query-80",
                "voice": {
                    "file_id": "direct-voice-file-id",
                    "file_unique_id": "direct-voice-unique-id",
                    "duration": 3,
                    "file_size": 10,
                },
            }
        },
    )

    await adapter._handle_guest_update(update, None)

    event = adapter.handle_message.await_args.args[0]
    assert event.text.startswith("@aster ouve isso")
    assert event.message_type == telegram_base.MessageType.VOICE
    assert event.media_urls == ["/tmp/guest-direct.ogg"]
    assert event.media_types == ["audio/ogg"]


@pytest.mark.asyncio
@pytest.mark.parametrize("field", ["photo", "video", "audio", "voice", "document"])
async def test_guest_reply_registry_routes_supported_file_media(adapter, field):
    reply = SimpleNamespace(
        photo=None,
        video=None,
        audio=None,
        voice=None,
        document=None,
        sticker=None,
        location=None,
        venue=None,
    )
    setattr(reply, field, [object()] if field == "photo" else object())
    message = SimpleNamespace(reply_to_message=reply)
    event = SimpleNamespace(
        text="@aster olha isso",
        message_type=telegram_base.MessageType.TEXT,
        media_urls=[],
        media_types=[],
    )

    async def cache_replied_media(_message, target_event):
        target_event.media_urls.append("/tmp/replied-media")
        target_event.media_types.append("audio/ogg" if field == "voice" else "application/test")

    adapter._cache_replied_media = AsyncMock(side_effect=cache_replied_media)

    await adapter._enrich_guest_reply(message, event)

    adapter._cache_replied_media.assert_awaited_once_with(message, event)
    if field == "voice":
        assert event.message_type == telegram_base.MessageType.VOICE


@pytest.mark.asyncio
@pytest.mark.parametrize("voice_cached", [False, True])
async def test_replied_voice_does_not_reclassify_existing_photo(adapter, voice_cached):
    reply = SimpleNamespace(voice=object())
    message = SimpleNamespace(reply_to_message=reply)
    event = SimpleNamespace(
        text="@aster olha e ouve",
        message_type=telegram_base.MessageType.PHOTO,
        media_urls=["/tmp/direct-photo.jpg"],
        media_types=["image/jpeg"],
    )

    async def cache_replied_media(_message, target_event):
        if voice_cached:
            target_event.media_urls.append("/tmp/replied-voice.ogg")
            target_event.media_types.append("audio/ogg")

    adapter._cache_replied_media = AsyncMock(side_effect=cache_replied_media)

    await adapter._enrich_guest_reply_media(message, reply, event)

    assert event.message_type == telegram_base.MessageType.PHOTO
    assert event.media_types == (
        ["image/jpeg", "audio/ogg"] if voice_cached else ["image/jpeg"]
    )


@pytest.mark.asyncio
async def test_replied_photo_makes_direct_voice_event_mime_routed(adapter):
    reply = SimpleNamespace(voice=None, photo=[object()])
    message = SimpleNamespace(reply_to_message=reply)
    event = SimpleNamespace(
        text="@aster ouve e olha",
        message_type=telegram_base.MessageType.VOICE,
        media_urls=["/tmp/direct-voice.ogg"],
        media_types=["audio/ogg"],
    )

    async def cache_replied_media(_message, target_event):
        target_event.media_urls.append("/tmp/replied-photo.jpg")
        target_event.media_types.append("image/jpeg")

    adapter._cache_replied_media = AsyncMock(side_effect=cache_replied_media)

    await adapter._enrich_guest_reply_media(message, reply, event)

    assert event.message_type == telegram_base.MessageType.TEXT
    assert event.media_types == ["audio/ogg", "image/jpeg"]


@pytest.mark.asyncio
async def test_guest_reply_registry_appends_location_context(adapter):
    reply = SimpleNamespace(
        photo=None,
        video=None,
        audio=None,
        voice=None,
        document=None,
        sticker=None,
        location=SimpleNamespace(latitude=40.4168, longitude=-3.7038),
        venue=None,
    )
    message = SimpleNamespace(reply_to_message=reply)
    event = SimpleNamespace(
        text="@aster o que tem perto?",
        message_type=telegram_base.MessageType.TEXT,
        media_urls=[],
        media_types=[],
    )

    await adapter._enrich_guest_reply(message, event)

    assert event.message_type == telegram_base.MessageType.LOCATION
    assert "@aster o que tem perto?" in event.text
    assert "latitude: 40.4168" in event.text
    assert "longitude: -3.7038" in event.text


@pytest.mark.asyncio
async def test_guest_reply_registry_appends_sticker_description(adapter):
    reply = SimpleNamespace(
        photo=None,
        video=None,
        audio=None,
        voice=None,
        document=None,
        sticker=object(),
        location=None,
        venue=None,
    )
    message = SimpleNamespace(reply_to_message=reply)
    event = SimpleNamespace(
        text="@aster reage",
        message_type=telegram_base.MessageType.TEXT,
        media_urls=[],
        media_types=[],
    )

    async def describe_sticker(_reply, target_event):
        target_event.text = "[Sticker: dramatic cat]"

    adapter._handle_sticker = AsyncMock(side_effect=describe_sticker)

    await adapter._enrich_guest_reply(message, event)

    adapter._handle_sticker.assert_awaited_once_with(reply, event)
    assert event.message_type == telegram_base.MessageType.STICKER
    assert event.text == "@aster reage\n\n[Sticker: dramatic cat]"


@pytest.mark.asyncio
async def test_unauthorized_guest_update_is_ignored(adapter):
    adapter.config = SimpleNamespace(extra={"allow_from": ["7"]})
    adapter.handle_message = AsyncMock()
    update = SimpleNamespace(
        update_id=78,
        api_kwargs={
            "guest_message": {
                "message_id": 10,
                "date": 0,
                "chat": {"id": 999, "type": "group"},
                "from": {"id": 42, "is_bot": False, "first_name": "Roz"},
                "text": "@aster oi",
                "guest_query_id": "query-78",
            }
        },
    )

    await adapter._handle_guest_update(update, None)

    adapter.handle_message.assert_not_awaited()
    assert adapter._guest_queries == {}


@pytest.mark.asyncio
async def test_normal_status_updates_delegate_to_bundled_adapter(adapter, monkeypatch):
    expected = SendResult(success=True, message_id="status-1")
    parent_status = AsyncMock(return_value=expected)
    monkeypatch.setattr(
        telegram_base.TelegramAdapter,
        "send_or_update_status",
        parent_status,
    )

    result = await adapter.send_or_update_status(
        "16715013",
        "tool",
        "Searching…",
        metadata={"thread_id": "8"},
    )

    assert result is expected
    parent_status.assert_awaited_once_with(
        "16715013",
        "tool",
        "Searching…",
        metadata={"thread_id": "8"},
    )


@pytest.mark.asyncio
async def test_normal_send_delegates_unchanged_to_bundled_adapter(reaction_adapter, monkeypatch):
    expected = SendResult(success=True, message_id="123")
    parent_send = AsyncMock(return_value=expected)
    monkeypatch.setattr(telegram_base.TelegramAdapter, "send", parent_send)

    result = await reaction_adapter.send("16715013", "normal", reply_to="8", metadata={"notify": True})

    assert result is expected
    parent_send.assert_awaited_once_with(
        "16715013", "normal", reply_to="8", metadata={"notify": True}
    )


@pytest.mark.asyncio
async def test_guest_result_uses_bot_name_and_truncates_long_text(adapter):
    chat_id = guest_chat_id("query-long")
    adapter._remember_guest_query(chat_id, "query-long")

    result = await adapter.send(chat_id, "x" * 5000, metadata={"notify": True})

    assert result.success is True
    _, data = adapter._bot._post.await_args.args
    article = data["result"]
    assert article.title == "Test Bot"
    assert telegram_base.utf16_len(article.input_message_content.message_text) <= 4096


def test_guest_query_state_is_bounded(adapter):
    adapter.MAX_RETAINED_QUERIES = 2
    adapter._remember_guest_query("guest:one", "one")
    adapter._remember_guest_query("guest:two", "two")
    adapter._remember_guest_query("guest:three", "three")

    assert set(adapter._guest_queries) == {"guest:two", "guest:three"}
