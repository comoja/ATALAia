"""
Module for handling external communications, like Telegram alerts.
"""
import logging
import os
import re
import asyncio
import io
from telegram import Bot
from telegram.error import TelegramError, RetryAfter
from middleware.database import dbManager


logger = logging.getLogger(__name__)

def _clean_html_for_telegram(text: str) -> str:
    """
    Cleans and formats HTML-like text for Telegram.
    - Processes a custom <center> tag for text alignment.
    - Strips unsupported HTML tags.
    """
    if not isinstance(text, str):
        return ""

    def centerTextReplacer(match):
        content = match.group(1)
        maxWidth = 40  # Assumed width for centering
        # Limpiar tags HTML para medir longitud visual exacta
        visualText = re.sub(r'<.*?>', '', content)
        spacesNeeded = (maxWidth - len(visualText)) // 2
        return " " * spacesNeeded + content if spacesNeeded > 0 else content

    text = re.sub(r'<center>(.*?)</center>', centerTextReplacer, text, flags=re.DOTALL)
    
    # List of tags supported by Telegram
    allowedTags = {'b', 'strong', 'i', 'em', 'u', 'ins', 's', 'strike', 'del', 'a', 'code', 'pre'}
    
    def stripUnsupportedTags(match):
        fullTag = match.group(0)
        tagName = match.group(1).lower().strip('/')
        return fullTag if tagName in allowedTags else ""

    return re.sub(r'<(/?\w+).*?>', stripUnsupportedTags, text)

ADMIN_PDF_PASSWORD = "4T4L4.i@"

def _ensure_admin_pdf_encrypted(filePath: str, password: str = ADMIN_PDF_PASSWORD) -> str:
    """Cifra automáticamente cualquier PDF dirigido a Cuenta #1 con la contraseña institucional."""
    if not filePath or not str(filePath).lower().endswith(".pdf") or not os.path.exists(filePath):
        return filePath
    try:
        from pypdf import PdfReader, PdfWriter
        reader = PdfReader(filePath)
        if reader.is_encrypted:
            return filePath
        writer = PdfWriter()
        for page in reader.pages:
            writer.add_page(page)
        writer.encrypt(user_password=password, owner_password=password)
        tmpPath = f"{filePath}.enc.tmp.pdf"
        with open(tmpPath, "wb") as f:
            writer.write(f)
        os.replace(tmpPath, filePath)
        logger.info(f"🔒 PDF cifrado automáticamente para Cuenta #1: {filePath}")
    except Exception as ex:
        logger.error(f"⚠️ Error cifrando PDF para Cuenta #1 ({filePath}): {ex}")
    return filePath

async def alertaInmediata(id, mensaje, prioridad=True, filePath=None):
    cuentas = dbManager.getAccount(id)
    
    if cuentas:
        cuenta = cuentas[0]
        token = cuenta.get('tokenMsg') or cuenta.get('TokenMsg')
        chat_id = cuenta.get('idGrupoMsg') or cuenta.get('IdGrupoMsg')
        if filePath:
            try:
                if int(id) == 1 and str(filePath).lower().endswith(".pdf"):
                    filePath = _ensure_admin_pdf_encrypted(filePath)
            except Exception:
                pass
            await sendTelegramDocument(token, chat_id, filePath=filePath, caption=mensaje, highPriority=prioridad)
        else:
            await sendTelegramAlert(token, chat_id, message=mensaje, highPriority=prioridad) 

async def sendTelegramDocument(token: str, chatId: str, filePath: str, caption: str = None, highPriority: bool = True):
    """
    Sends a document to a Telegram chat with intelligent retry on flood control.
    Returns message_id on success, None on failure.
    """
    if not filePath or not token or not chatId:
        logger.warning("Envío de documento de Telegram omitido por falta de archivo, token o chatId.")
        return None

    bot = Bot(token=token)
    cleanedCaption = _clean_html_for_telegram(caption) if caption else None
    
    max_retries = 3
    for attempt in range(max_retries):
        try:
            with open(filePath, 'rb') as doc_file:
                sent_message = await bot.send_document(
                    chat_id=chatId, 
                    document=doc_file,
                    caption=cleanedCaption, 
                    parse_mode='HTML', 
                    disable_notification=not highPriority
                )
            logger.info(f"✅ Documento {filePath} enviado con éxito a {chatId}.")
            return sent_message.message_id

        except RetryAfter as e:
            wait_time = e.retry_after + 1
            logger.warning(f"⚠️ Flood control excedido en documento. Esperando {wait_time}s antes del reintento {attempt + 1}/{max_retries}...")
            await asyncio.sleep(wait_time)
            
        except TelegramError as e:
            logger.error(f"Error en intento {attempt + 1} al enviar documento a {chatId}: {e}")
            if attempt < max_retries - 1:
                await asyncio.sleep(2)
            else:
                logger.critical(f"❌ Error fatal de Telegram enviando documento tras {max_retries} intentos: {e}")
                
    return None

async def sendTelegramAlert(token: str, chatId: str, message: str, highPriority: bool = True, photoBytes: io.BytesIO = None):
    """
    Sends a message to a Telegram chat with intelligent retry on flood control.
    If photoBytes is provided, sends it as a photo with the message as caption.
    Returns message_id on success, None on failure.
    """
    if not message or not token or not chatId:
        logger.warning("Alerta de Telegram omitida por falta de mensaje, token o chatId.")
        return None

    bot = Bot(token=token)
    cleanedMessage = _clean_html_for_telegram(message)
    
    max_retries = 3
    for attempt in range(max_retries):
        try:
            if photoBytes:
                # Ensure the stream is positioned at the start
                photoBytes.seek(0)
                
                sent_message = await bot.send_photo(
                    chat_id=chatId,
                    photo=photoBytes,
                    caption=None,
                    parse_mode='HTML',
                    disable_notification=not highPriority
                )
            else:
                sent_message = await bot.send_message(
                    chat_id=chatId, 
                    text=cleanedMessage, 
                    parse_mode='HTML', 
                    disable_notification=not highPriority
                )
                
            if attempt > 0:
                logger.info(f"✅ Alerta de Telegram enviada {cleanedMessage[:100]} a {chatId} tras {attempt} reintentos.")
            else:
                logger.debug(f"Alerta de Telegram enviada {cleanedMessage[:100]} a chatId {chatId}")
            return sent_message.message_id

        except RetryAfter as e:
            wait_time = e.retry_after + 1
            logger.warning(f"⚠️ Flood control excedido. Esperando {wait_time}s antes del reintento {attempt + 1}/{max_retries}...")
            await asyncio.sleep(wait_time)
            
        except TelegramError as e:
            logger.error(f"Error en intento {attempt + 1} al enviar a {chatId}: {e}")
            if attempt < max_retries - 1:
                await asyncio.sleep(2)
            else:
                logger.critical(f"❌ Error fatal de Telegram tras {max_retries} intentos: {e}")
                
    return None

async def deleteTelegramMessage(token: str, chatId: str, messageId: int):
    """
    Deletes a message from a Telegram chat.
    """
    if not token or not chatId or not messageId:
        logger.warning("No se puede eliminar mensaje: falta token, chatId o messageId.")
        return False
    
    bot = Bot(token=token)
    
    try:
        await bot.delete_message(chat_id=chatId, message_id=messageId)
        logger.info(f"Mensaje {messageId} eliminado del chat {chatId}")
        return True
    except TelegramError as e:
        logger.error(f"Error al eliminar mensaje {messageId} de {chatId}: {e}")
        return False
