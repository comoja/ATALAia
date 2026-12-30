from sqlalchemy import create_engine, Column, Integer, String, Boolean, Float, ForeignKey, DateTime, UniqueConstraint
from sqlalchemy.orm import declarative_base, sessionmaker
from datetime import datetime

import sys
import os
# Añadimos la raíz del proyecto al sys.path para poder importar el middleware
sys.path.append(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

DB_USER = os.getenv("DB_USER", "root")
DB_PASSWORD = os.getenv("DB_PASSWORD", "M1x&J34ny")
DB_HOST = os.getenv("DB_HOST", "127.0.0.1")
DB_DATABASE = os.getenv("DB_DATABASE", "atalaia")

SQLALCHEMY_DATABASE_URL = f"mysql+pymysql://{DB_USER}:{DB_PASSWORD}@{DB_HOST}/{DB_DATABASE}"

engine = create_engine(
    SQLALCHEMY_DATABASE_URL,
    pool_size=15,
    max_overflow=10,
    pool_recycle=1800,
    pool_pre_ping=True
)
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)

Base = declarative_base()

class Role(Base):
    """
    Roles institucionales para control de acceso.
    """
    __tablename__ = "role"

    idRole = Column(Integer, primary_key=True, autoincrement=True)
    nameRole = Column(String(50), unique=True, nullable=False)
    description = Column(String(255))

class Usuario(Base):
    """
    Tabla corporativa de usuarios de ATALAia.
    """
    __tablename__ = "usuario"

    idUsuario          = Column(Integer, primary_key=True, autoincrement=True)
    username           = Column(String(50), unique=True, nullable=False)
    passwordHash       = Column(String(255), nullable=False)
    passwordUpdatedAt  = Column(DateTime, nullable=True)
    mustChangePassword = Column(Integer, default=0)
    email              = Column(String(100))
    nombre             = Column(String(100), nullable=True)
    apellidoPaterno    = Column(String(100), nullable=True)
    apellidoMaterno    = Column(String(100), nullable=True)
    idRole             = Column(Integer, nullable=False)
    status             = Column(Integer, default=1)

class Menu(Base):
    """
    Navegación dinámica por roles.
    """
    __tablename__ = "menu"

    idMenu = Column(Integer, primary_key=True, autoincrement=True)
    nameMenu = Column(String(50), nullable=False)
    url = Column(String(255), nullable=False)
    icon = Column(String(50))
    parentId = Column(Integer, nullable=True)

class RoleMenu(Base):
    """
    Relación de asignación de menús autorizados por rol.
    """
    __tablename__ = "rolemenu"

    idRole = Column(Integer, primary_key=True)
    idMenu = Column(Integer, primary_key=True)

class Symbol(Base):
    """
    Tabla unificada máster de administración de símbolos para ATALAia y Sentinel.
    """
    __tablename__ = "symbols"

    symbol = Column(String(10), primary_key=True, index=True)
    tipo = Column(String(10), nullable=False)
    activoRatio = Column(Integer, default=1)
    activoSentinel = Column(Integer, default=1)
    min_lots = Column(Float, default=1000.0)
    broker = Column(Integer, default=0)
    precioMaximo = Column(Float, nullable=True)
    precioMinimo = Column(Float, nullable=True)
    Excent = Column(String(100), nullable=True)
    FOREX = Column(String(20), nullable=True)
    MT5 = Column(String(20), nullable=True)
    TradingView = Column(String(20), nullable=True)

class RatioSymbol(Base):
    """
    Alias ORM de compatibilidad que apunta directamente a la tabla maestra 'symbols'
    (mapeando Activo -> activoRatio).
    """
    __tablename__ = "symbols"
    __table_args__ = {"extend_existing": True}

    symbol = Column(String(10), primary_key=True, index=True)
    Activo = Column("activoRatio", Integer, default=1)
    tipo = Column(String(10))

class Cuenta(Base):
    """
    Tabla corporativa de cuentas de trading en Sentinel/ATALAia.
    """
    __tablename__ = "cuenta"

    idCuenta = Column(Integer, primary_key=True, autoincrement=True)
    Nombre = Column(String(100), nullable=False)
    correo = Column(String(150), nullable=True)
    Capital = Column(Float, default=0.0)
    ganancia = Column(Float, default=1.0) # Representa el riesgo base de la cuenta
    Activo = Column(Integer, default=1)
    TokenMsg = Column(String(255), nullable=True)
    idGrupoMsg = Column(String(50), nullable=True)
    riesgoPorOperacion = Column(Float, default=1.0)
    comision = Column(Float, default=0.0)
    Concentradora = Column(Integer, default=0)
    indicadorMargen = Column(Float, default=200.0)
    pctConservador = Column(Float, default=40.0)
    pctModerado = Column(Float, default=30.0)
    pctAgresivo = Column(Float, default=30.0)
    pctBlindaje = Column(Float, default=30.0)
    porcentajePerdida = Column(Float, default=1.5)

class SentinelSymbol(Base):
    """
    Alias ORM de compatibilidad que apunta directamente a la tabla maestra 'symbols'
    (mapeando Activo -> activoSentinel).
    """
    __tablename__ = "symbols"
    __table_args__ = {"extend_existing": True}

    symbol = Column(String(20), primary_key=True, index=True)
    Activo = Column("activoSentinel", Integer, default=1)
    min_lots = Column(Float, default=1000.0)
    broker = Column(Integer, default=0)
    precioMaximo = Column(Float, nullable=True)
    precioMinimo = Column(Float, nullable=True)
    Excent = Column(String(100), nullable=True)

class UserRatio(Base):
    """
    Tabla de relación entre usuario, cuenta y ratios guardados a analizar.
    """
    __tablename__ = "user_ratios"
    __table_args__ = (UniqueConstraint("idCuenta", "numerador", "denominador", name="ukUserRatioPair"),)

    id = Column(Integer, primary_key=True, autoincrement=True)
    idUsuario = Column(Integer, ForeignKey("usuario.idUsuario"), nullable=False, index=True)
    idCuenta = Column(Integer, ForeignKey("cuenta.idCuenta"), nullable=False, index=True)
    numerador = Column(String(20), nullable=False)
    denominador = Column(String(20), nullable=False)
    Temporalidad = Column(String(20), nullable=False)
    periodo = Column(Integer, default=180)

    @property
    def dias(self):
        return self.periodo

    @dias.setter
    def dias(self, value):
        self.periodo = value
    EMARapida = Column(Integer, default=3)
    EMALenta = Column(Integer, default=20)
    operar = Column(Boolean, default=True)
    cierreDivergencia = Column(Integer, default=2)
    tipoCierre = Column(String(20), default="Diferencia")
    umbralDiferencia = Column(Float, default=0.2)
    salirBreakeven = Column(Boolean, default=False)
    usarTSL = Column(Boolean, default=True)
    tipoEntrada = Column(String(20), default="Selectiva")
    accionCierre = Column(String(20), default="Continua")
    borrado = Column(Boolean, default=False, nullable=False)
    createdAt = Column(DateTime, default=datetime.utcnow)
    fixedMinA = Column(Float, nullable=True)
    fixedMaxA = Column(Float, nullable=True)
    fixedMinB = Column(Float, nullable=True)
    fixedMaxB = Column(Float, nullable=True)
    origen = Column(String(20), default="MANUAL", nullable=False)
    estadoRecomendacion = Column(String(20), default="MANUAL", nullable=False)
    fechaRecomendacion = Column(DateTime, nullable=True)

class UserCart(Base):
    """
    Tabla de relación entre usuario, cuenta y pares guardados para la estrategia CART
    (Canal Adaptativo de Ruido por Tendencia).
    """
    __tablename__ = "userCART"
    __table_args__ = (UniqueConstraint("idCuenta", "symbol", name="ukUserCartSymbol"),)

    id = Column(Integer, primary_key=True, autoincrement=True)
    idUsuario = Column(Integer, ForeignKey("usuario.idUsuario"), nullable=False, index=True)
    idCuenta = Column(Integer, ForeignKey("cuenta.idCuenta"), nullable=False, index=True)
    symbol = Column(String(20), nullable=False)
    Temporalidad = Column(String(20), nullable=False, default="1h")
    periodo = Column(Integer, default=180)
    EMARapida = Column(Integer, default=2)
    EMALenta = Column(Integer, default=20)
    carWindow = Column(Integer, default=20)
    emaSugerida = Column(Integer, default=20, nullable=True)
    carMultiplier = Column(Float, default=1.0)
    operar = Column(Boolean, default=True)
    tipoCierre = Column(String(20), default="Tolerante")
    umbralDiferencia = Column(Float, default=0.2)
    salirBreakeven = Column(Boolean, default=False)
    usarTSL = Column(Boolean, default=True)
    esperarCierreVela = Column(Boolean, default=False)
    tipoEntrada = Column(String(20), default="Selectiva")
    accionCierre = Column(String(20), default="Continua")
    borrado = Column(Boolean, default=False, nullable=False)
    createdAt = Column(DateTime, default=datetime.utcnow)
    fixedMin = Column(Float, nullable=True)
    fixedMax = Column(Float, nullable=True)
    filtroHorario = Column(Boolean, default=True)
    horaInicio = Column(String(5), default="08:00")
    horaFin = Column(String(5), default="16:00")
    origen = Column(String(20), default="MANUAL", nullable=False)
    estadoRecomendacion = Column(String(20), default="MANUAL", nullable=False)
    fechaRecomendacion = Column(DateTime, nullable=True)

class UserSniper(Base):
    """
    Tabla de relación entre usuario, cuenta y pares guardados para la estrategia SNIPER
    (Smart Order Block, Momentum & Machine Learning Precision).
    """
    __tablename__ = "userSNIPER"
    __table_args__ = (UniqueConstraint("idCuenta", "symbol", name="ukUserSniperSymbol"),)

    id = Column(Integer, primary_key=True, autoincrement=True)
    idUsuario = Column(Integer, ForeignKey("usuario.idUsuario"), nullable=False, index=True)
    idCuenta = Column(Integer, ForeignKey("cuenta.idCuenta"), nullable=False, index=True)
    symbol = Column(String(20), nullable=False)
    Temporalidad = Column(String(20), nullable=False, default="15min")
    periodo = Column(Integer, default=180)
    createdAt = Column(DateTime, default=datetime.utcnow)
    minConfidence = Column(Float, nullable=True)
    minRr = Column(Float, nullable=True)
    maxRr = Column(Float, nullable=True)
    operar = Column(Boolean, default=True)
    borrado = Column(Boolean, default=False, nullable=False)
    accionCierre = Column(String(20), default="Continua")
    tipoCierre = Column(String(20), default="Estructural")
    usarBreakEven = Column(Boolean, default=True)
    usarTSL = Column(Boolean, default=False)
    filtroHorario = Column(Boolean, default=True)
    horaInicio = Column(String(5), default="08:00")
    horaFin = Column(String(5), default="16:00")
    horaInicio2 = Column(String(5), nullable=True, default=None)
    horaFin2 = Column(String(5), nullable=True, default=None)
    multiplicadorRiesgo = Column(Float, default=1.0, nullable=False)
    origen = Column(String(20), default="MANUAL", nullable=False)
    estadoRecomendacion = Column(String(20), default="MANUAL", nullable=False)
    fechaRecomendacion = Column(DateTime, nullable=True)

class UserBreakout(Base):
    """
    Tabla de relación entre usuario, cuenta y pares guardados para la estrategia BREAKOUT
    (Ruptura de Rango Apertura NY / Londres).
    """
    __tablename__ = "userBREAKOUT"
    __table_args__ = (UniqueConstraint("idCuenta", "symbol", name="ukUserBreakoutSymbol"),)

    id = Column(Integer, primary_key=True, autoincrement=True)
    idUsuario = Column(Integer, ForeignKey("usuario.idUsuario"), nullable=False, index=True)
    idCuenta = Column(Integer, ForeignKey("cuenta.idCuenta"), nullable=False, index=True)
    symbol = Column(String(50), nullable=False)
    Temporalidad = Column(String(20), nullable=False, default="5min")
    periodo = Column(Integer, default=180)
    createdAt = Column(DateTime, default=datetime.utcnow)
    sesion = Column(String(20), default="NY", nullable=False)
    horaInicio = Column(String(5), default="08:30", nullable=False)
    duracionRangoMin = Column(Integer, default=15, nullable=False)
    horaFin = Column(String(5), default="11:00", nullable=False)
    minRr = Column(Float, default=1.0)
    maxRr = Column(Float, default=2.0)
    operar = Column(Boolean, default=True)
    borrado = Column(Boolean, default=False, nullable=False)
    accionCierre = Column(String(20), default="Continua")
    tipoCierre = Column(String(20), default="Estructural")
    modoEntrada = Column(String(20), default="OB_RETEST", nullable=False)
    usarBreakEven = Column(Boolean, default=True)
    usarTSL = Column(Boolean, default=False)
    usarEma200 = Column(Boolean, default=True)
    usarImpulseMacd = Column(Boolean, default=True)
    cuerpoVelaMin = Column(Float, default=0.60)
    multiplicadorRiesgo = Column(Float, default=1.0, nullable=False)
    origen = Column(String(20), default="MANUAL", nullable=False)
    estadoRecomendacion = Column(String(20), default="MANUAL", nullable=False)
    fechaRecomendacion = Column(DateTime, nullable=True)


class UserSilverBullet(Base):
    """
    Tabla de relación entre usuario, cuenta y pares guardados para la estrategia SILVER BULLET
    (ICT Liquidity Sweep + MSS + Fair Value Gap en ventanas London Open / NY Opening / NY AM / NY PM).
    """
    __tablename__ = "userSILVERBULLET"
    __table_args__ = (UniqueConstraint("idCuenta", "symbol", name="ukUserSilverBulletSymbol"),)

    id = Column(Integer, primary_key=True, autoincrement=True)
    idUsuario = Column(Integer, ForeignKey("usuario.idUsuario"), nullable=False, index=True)
    idCuenta = Column(Integer, ForeignKey("cuenta.idCuenta"), nullable=False, index=True)
    symbol = Column(String(50), nullable=False)
    Temporalidad = Column(String(20), nullable=False, default="5min")
    periodo = Column(Integer, default=60)
    createdAt = Column(DateTime, default=datetime.utcnow)
    ventana = Column(String(25), default="ALL", nullable=False)
    fvgMinPct = Column(Float, default=0.0001, nullable=False)
    minAdx = Column(Float, default=15.0, nullable=False)
    minRr = Column(Float, default=1.5)
    maxRr = Column(Float, default=3.0)
    usarFiltroHtf = Column(Boolean, default=False)
    operar = Column(Boolean, default=False)
    borrado = Column(Boolean, default=False, nullable=False)
    accionCierre = Column(String(20), default="Continua")
    tipoCierre = Column(String(20), default="Estructural")
    usarBreakEven = Column(Boolean, default=True)
    usarTSL = Column(Boolean, default=False)
    modoEntrada = Column(String(25), default="SILVER_BULLET", nullable=False)
    multiplicadorRiesgo = Column(Float, default=1.0, nullable=False)
    origen = Column(String(20), default="MANUAL", nullable=False)
    estadoRecomendacion = Column(String(20), default="MANUAL", nullable=False)
    fechaRecomendacion = Column(DateTime, nullable=True)


class UserQTrend(Base):
    """
    Tabla de relación entre usuario, cuenta y pares guardados para la estrategia QTREND
    (Confluencia SuperTrend ATR Stop + Q-Trend EMAs Rápida/Lenta de Sentinel).
    """
    __tablename__ = "userQTREND"
    __table_args__ = (UniqueConstraint("idCuenta", "symbol", name="ukUserQTrendSymbol"),)

    id = Column(Integer, primary_key=True, autoincrement=True)
    idUsuario = Column(Integer, ForeignKey("usuario.idUsuario"), nullable=False, index=True)
    idCuenta = Column(Integer, ForeignKey("cuenta.idCuenta"), nullable=False, index=True)
    symbol = Column(String(50), nullable=False)
    Temporalidad = Column(String(20), nullable=False, default="15min")
    periodo = Column(Integer, default=60)
    createdAt = Column(DateTime, default=datetime.utcnow)
    supertrendPeriod = Column(Integer, default=10, nullable=False)
    supertrendMultiplier = Column(Float, default=3.0, nullable=False)
    qtrendFast = Column(Integer, default=11, nullable=False)
    qtrendSlow = Column(Integer, default=26, nullable=False)
    minRr = Column(Float, default=1.5)
    maxCrossAge = Column(Integer, default=3, nullable=False)
    usarFiltroAtr = Column(Boolean, default=True)
    operar = Column(Boolean, default=False)
    borrado = Column(Boolean, default=False, nullable=False)
    accionCierre = Column(String(20), default="Continua")
    tipoCierre = Column(String(20), default="Estructural")
    usarBreakEven = Column(Boolean, default=True)
    usarTSL = Column(Boolean, default=False)
    multiplicadorRiesgo = Column(Float, default=1.0, nullable=False)
    origen = Column(String(20), default="MANUAL", nullable=False)
    estadoRecomendacion = Column(String(20), default="MANUAL", nullable=False)
    fechaRecomendacion = Column(DateTime, nullable=True)


class UserVwap(Base):
    """
    Tabla de relación entre usuario, cuenta y pares guardados para la estrategia VWAP
    (EMA 9/21 + VWAP de sesión + ADX Momentum + Ruptura de vela de confirmación).
    """
    __tablename__ = "userVWAP"
    __table_args__ = (UniqueConstraint("idCuenta", "symbol", name="ukUserVwapSymbol"),)

    id = Column(Integer, primary_key=True, autoincrement=True)
    idUsuario = Column(Integer, ForeignKey("usuario.idUsuario"), nullable=False, index=True)
    idCuenta = Column(Integer, ForeignKey("cuenta.idCuenta"), nullable=False, index=True)
    symbol = Column(String(50), nullable=False)
    Temporalidad = Column(String(20), nullable=False, default="15min")
    periodo = Column(Integer, default=60)
    createdAt = Column(DateTime, default=datetime.utcnow)
    emaFast = Column(Integer, default=9, nullable=False)
    emaSlow = Column(Integer, default=21, nullable=False)
    adxPeriod = Column(Integer, default=14, nullable=False)
    minAdx = Column(Float, default=20.0, nullable=False)
    minRr = Column(Float, default=2.0, nullable=False)
    maxCrossAge = Column(Integer, default=12, nullable=False)
    operar = Column(Boolean, default=False)
    borrado = Column(Boolean, default=False, nullable=False)
    accionCierre = Column(String(20), default="Continua")
    tipoCierre = Column(String(20), default="Estructural")
    usarBreakEven = Column(Boolean, default=True)
    usarTSL = Column(Boolean, default=False)
    multiplicadorRiesgo = Column(Float, default=1.0, nullable=False)
    origen = Column(String(20), default="MANUAL", nullable=False)
    estadoRecomendacion = Column(String(20), default="MANUAL", nullable=False)
    fechaRecomendacion = Column(DateTime, nullable=True)


class UserPatron4h(Base):
    """
    Tabla de relación entre usuario, cuenta y pares guardados para la estrategia PATRON4H
    (Swing institucional 4H con Desplazamiento + Fair Value Gap de Sentinel).
    """
    __tablename__ = "userPATRON4H"
    __table_args__ = (UniqueConstraint("idCuenta", "symbol", name="ukUserPatron4hSymbol"),)

    id = Column(Integer, primary_key=True, autoincrement=True)
    idUsuario = Column(Integer, ForeignKey("usuario.idUsuario"), nullable=False, index=True)
    idCuenta = Column(Integer, ForeignKey("cuenta.idCuenta"), nullable=False, index=True)
    symbol = Column(String(50), nullable=False)
    Temporalidad = Column(String(20), nullable=False, default="4h")
    periodo = Column(Integer, default=60)
    createdAt = Column(DateTime, default=datetime.utcnow)
    fvgMinPct = Column(Float, default=0.0001, nullable=False)
    displacementPct = Column(Float, default=0.0005, nullable=False)
    atrMult = Column(Float, default=1.5, nullable=False)
    minRr = Column(Float, default=1.5, nullable=False)
    operar = Column(Boolean, default=False)
    borrado = Column(Boolean, default=False, nullable=False)
    accionCierre = Column(String(20), default="Continua")
    tipoCierre = Column(String(20), default="Estructural")
    usarBreakEven = Column(Boolean, default=True)
    usarTSL = Column(Boolean, default=False)
    multiplicadorRiesgo = Column(Float, default=1.0, nullable=False)
    origen = Column(String(20), default="MANUAL", nullable=False)
    estadoRecomendacion = Column(String(20), default="MANUAL", nullable=False)
    fechaRecomendacion = Column(DateTime, nullable=True)


class UserSpeedBot(Base):
    """
    Tabla de relación entre usuario, cuenta y pares guardados para la estrategia SPEEDBOT
    (Momentum de velas explosivas institucionales ATR + Body Ratio + Confirmación).
    """
    __tablename__ = "userSPEEDBOT"
    __table_args__ = (UniqueConstraint("idCuenta", "symbol", name="ukUserSpeedBotSymbol"),)

    id = Column(Integer, primary_key=True, autoincrement=True)
    idUsuario = Column(Integer, ForeignKey("usuario.idUsuario"), nullable=False, index=True)
    idCuenta = Column(Integer, ForeignKey("cuenta.idCuenta"), nullable=False, index=True)
    symbol = Column(String(50), nullable=False)
    Temporalidad = Column(String(20), nullable=False, default="15min")
    periodo = Column(Integer, default=60)
    createdAt = Column(DateTime, default=datetime.utcnow)
    atrMult = Column(Float, default=1.2, nullable=False)
    bodyRatio = Column(Float, default=0.75, nullable=False)
    confirmRatio = Column(Float, default=0.30, nullable=False)
    minRr = Column(Float, default=2.0, nullable=False)
    operar = Column(Boolean, default=False)
    borrado = Column(Boolean, default=False, nullable=False)
    accionCierre = Column(String(20), default="Continua")
    tipoCierre = Column(String(20), default="Estructural")
    usarBreakEven = Column(Boolean, default=True)
    usarTSL = Column(Boolean, default=False)
    multiplicadorRiesgo = Column(Float, default=1.0, nullable=False)
    origen = Column(String(20), default="MANUAL", nullable=False)
    estadoRecomendacion = Column(String(20), default="MANUAL", nullable=False)
    fechaRecomendacion = Column(DateTime, nullable=True)


class UserSwing4h(Base):
    """
    Tabla de relación entre usuario, cuenta y pares guardados para la estrategia SWING4H
    (Swing Posicional 4H con ruptura de canal Donchian + EMA50 + ADX + Trailing Stop ATR).
    """
    __tablename__ = "userSWING4H"
    __table_args__ = (UniqueConstraint("idCuenta", "symbol", name="ukUserSwing4hSymbol"),)

    id = Column(Integer, primary_key=True, autoincrement=True)
    idUsuario = Column(Integer, ForeignKey("usuario.idUsuario"), nullable=False, index=True)
    idCuenta = Column(Integer, ForeignKey("cuenta.idCuenta"), nullable=False, index=True)
    symbol = Column(String(50), nullable=False)
    Temporalidad = Column(String(20), nullable=False, default="4h")
    periodo = Column(Integer, default=180)
    createdAt = Column(DateTime, default=datetime.utcnow)
    donchianPeriod = Column(Integer, default=15, nullable=False)
    emaPeriod = Column(Integer, default=50, nullable=False)
    minAdx = Column(Float, default=18.0, nullable=False)
    slAtrMult = Column(Float, default=1.8, nullable=False)
    trailAtrMult = Column(Float, default=1.5, nullable=False)
    minRr = Column(Float, default=3.0, nullable=False)
    operar = Column(Boolean, default=False)
    borrado = Column(Boolean, default=False, nullable=False)
    accionCierre = Column(String(20), default="Continua")
    tipoCierre = Column(String(20), default="Estructural")
    usarBreakEven = Column(Boolean, default=True)
    usarTSL = Column(Boolean, default=True)
    multiplicadorRiesgo = Column(Float, default=1.0, nullable=False)
    origen = Column(String(20), default="MANUAL", nullable=False)
    estadoRecomendacion = Column(String(20), default="MANUAL", nullable=False)
    fechaRecomendacion = Column(DateTime, nullable=True)


class UserPendulum(Base):
    """
    Tabla de relación entre usuario, cuenta y pares guardados para la estrategia PENDULUM
    (Reversión a la Media en Mercados Laterales: ADX bajo + Bandas de Bollinger + RSI + Rechazo).
    """
    __tablename__ = "userPENDULUM"
    __table_args__ = (UniqueConstraint("idCuenta", "symbol", name="ukUserPendulumSymbol"),)

    id = Column(Integer, primary_key=True, autoincrement=True)
    idUsuario = Column(Integer, ForeignKey("usuario.idUsuario"), nullable=False, index=True)
    idCuenta = Column(Integer, ForeignKey("cuenta.idCuenta"), nullable=False, index=True)
    symbol = Column(String(50), nullable=False)
    Temporalidad = Column(String(20), nullable=False, default="15min")
    periodo = Column(Integer, default=60)
    createdAt = Column(DateTime, default=datetime.utcnow)
    maxAdx = Column(Float, default=22.0, nullable=False)
    bbStd = Column(Float, default=2.0, nullable=False)
    rsiLow = Column(Float, default=34.0, nullable=False)
    slAtrMult = Column(Float, default=1.5, nullable=False)
    minRr = Column(Float, default=1.5, nullable=False)
    operar = Column(Boolean, default=False)
    borrado = Column(Boolean, default=False, nullable=False)
    accionCierre = Column(String(20), default="Continua")
    tipoCierre = Column(String(20), default="Estructural")
    usarBreakEven = Column(Boolean, default=True)
    usarTSL = Column(Boolean, default=False)
    multiplicadorRiesgo = Column(Float, default=1.0, nullable=False)
    origen = Column(String(20), default="MANUAL", nullable=False)
    estadoRecomendacion = Column(String(20), default="MANUAL", nullable=False)
    fechaRecomendacion = Column(DateTime, nullable=True)


class UserSweep(Base):
    """
    Tabla de relación entre usuario, cuenta y pares guardados para la estrategia SWEEP
    (Falsa Ruptura / Barrido de Liquidez · Turtle Soup con mecha de rechazo y cierre interno).
    """
    __tablename__ = "userSWEEP"
    __table_args__ = (UniqueConstraint("idCuenta", "symbol", name="ukUserSweepSymbol"),)

    id = Column(Integer, primary_key=True, autoincrement=True)
    idUsuario = Column(Integer, ForeignKey("usuario.idUsuario"), nullable=False, index=True)
    idCuenta = Column(Integer, ForeignKey("cuenta.idCuenta"), nullable=False, index=True)
    symbol = Column(String(50), nullable=False)
    Temporalidad = Column(String(20), nullable=False, default="1h")
    periodo = Column(Integer, default=90)
    createdAt = Column(DateTime, default=datetime.utcnow)
    lookback = Column(Integer, default=20, nullable=False)
    minWickRatio = Column(Float, default=0.35, nullable=False)
    slAtrBuffer = Column(Float, default=0.30, nullable=False)
    minRr = Column(Float, default=2.0, nullable=False)
    operar = Column(Boolean, default=False)
    borrado = Column(Boolean, default=False, nullable=False)
    accionCierre = Column(String(20), default="Continua")
    tipoCierre = Column(String(20), default="Estructural")
    usarBreakEven = Column(Boolean, default=True)
    usarTSL = Column(Boolean, default=False)
    multiplicadorRiesgo = Column(Float, default=1.0, nullable=False)
    origen = Column(String(20), default="MANUAL", nullable=False)
    estadoRecomendacion = Column(String(20), default="MANUAL", nullable=False)
    fechaRecomendacion = Column(DateTime, nullable=True)


class UserIchimoku(Base):
    """
    Tabla de relación entre usuario, cuenta y pares guardados para la estrategia ICHIMOKU
    (Ichimoku Kinko Hyo Cloud + Doble Kumo HTF + Kijun Stop de Sentinel).
    """
    __tablename__ = "userICHIMOKU"
    __table_args__ = (UniqueConstraint("idCuenta", "symbol", name="ukUserIchimokuSymbol"),)

    id = Column(Integer, primary_key=True, autoincrement=True)
    idUsuario = Column(Integer, ForeignKey("usuario.idUsuario"), nullable=False, index=True)
    idCuenta = Column(Integer, ForeignKey("cuenta.idCuenta"), nullable=False, index=True)
    symbol = Column(String(50), nullable=False)
    Temporalidad = Column(String(20), nullable=False, default="15min")
    periodo = Column(Integer, default=60)
    createdAt = Column(DateTime, default=datetime.utcnow)
    tenkanPeriod = Column(Integer, default=9, nullable=False)
    kijunPeriod = Column(Integer, default=26, nullable=False)
    senkouPeriod = Column(Integer, default=52, nullable=False)
    displacement = Column(Integer, default=26, nullable=False)
    minRr = Column(Float, default=1.5)
    usarFiltroHtf = Column(Boolean, default=True)
    usarFiltroBb = Column(Boolean, default=False)
    operar = Column(Boolean, default=False)
    borrado = Column(Boolean, default=False, nullable=False)
    accionCierre = Column(String(20), default="Continua")
    tipoCierre = Column(String(20), default="Estructural")
    usarBreakEven = Column(Boolean, default=True)
    usarTSL = Column(Boolean, default=False)
    multiplicadorRiesgo = Column(Float, default=1.0, nullable=False)
    origen = Column(String(20), default="MANUAL", nullable=False)
    estadoRecomendacion = Column(String(20), default="MANUAL", nullable=False)
    fechaRecomendacion = Column(DateTime, nullable=True)

class UsuarioCuenta(Base):
    """
    Tabla de relación entre usuarios y cuentas de trading (1 usuario administra N cuentas).
    """
    __tablename__ = "usuarioCuenta"
    __table_args__ = (
        UniqueConstraint("idUsuario", "idCuenta", name="ukUsuarioCuenta"),
    )

    idUsuarioCuenta = Column(Integer, primary_key=True, autoincrement=True)
    idUsuario = Column(Integer, ForeignKey("usuario.idUsuario"), nullable=False, index=True)
    idCuenta = Column(Integer, ForeignKey("cuenta.idCuenta"), nullable=False, index=True)
    activo = Column(Boolean, default=True, nullable=False)
    createdAt = Column(DateTime, default=datetime.utcnow)

class Broker(Base):
    """
    Catálogo de brokers y proveedores de ejecución (Oanda, Forex.com, MT5, Excent Capital).
    """
    __tablename__ = "broker"

    idBroker = Column(Integer, primary_key=True, autoincrement=True)
    nombre = Column(String(100), unique=True, nullable=False)
    activo = Column(Integer, default=1, nullable=False)
    createdAt = Column(DateTime, default=datetime.utcnow)

class BrokerCuenta(Base):
    """
    Asociación y credenciales de acceso de una cuenta con su broker asignado.
    """
    __tablename__ = "brokercuenta"

    idBrokerCuenta = Column(Integer, primary_key=True, autoincrement=True)
    idCuenta = Column(Integer, ForeignKey("cuenta.idCuenta"), nullable=False, index=True)
    idBroker = Column(Integer, ForeignKey("broker.idBroker"), nullable=False, index=True)
    tipoConexion = Column(String(20), default="PRIMARIA", nullable=False)
    loginUsuario = Column(String(150), nullable=True)
    tokenAcceso = Column(String(255), nullable=True)
    activo = Column(Integer, default=1, nullable=False)
    createdAt = Column(DateTime, default=datetime.utcnow)
    Servidor = Column(String(100), nullable=True)
    Apikey = Column(String(100), nullable=True)

# Crea las tablas si no existen en la BD "ATALAia" de forma resiliente
def init_db(max_retries=15, delay=2):
    """
    Intenta crear/verificar las tablas de BD de forma resiliente
    sin tumbar la aplicación si MySQL aún está iniciando.
    """
    import time
    for attempt in range(1, max_retries + 1):
        try:
            Base.metadata.create_all(bind=engine)
            return True
        except Exception as exc:
            if attempt == max_retries:
                print(f"❌ Error al inicializar tablas en MySQL tras {max_retries} intentos: {exc}")
                return False
            time.sleep(delay)
    return False

# Inicialización segura
init_db(max_retries=5, delay=1)
