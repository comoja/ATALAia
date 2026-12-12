from fastapi import APIRouter, HTTPException, Depends
from sqlalchemy.orm import Session
from pydantic import BaseModel
from typing import List, Optional
from datetime import datetime
import logging

from backend.database.models import SessionLocal, Usuario, Role, Menu, RoleMenu
from backend.services.security_service import (
    verifyPassword, 
    calculateSha256, 
    validatePasswordPolicy, 
    isPasswordExpired, 
    getDaysSincePasswordUpdate
)

router = APIRouter(prefix="/auth", tags=["Autenticación"])
logger = logging.getLogger(__name__)

# Dependencia para base de datos
def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()

# Modelos Pydantic para intercambio de datos (usando camelCase estrictamente)
class LoginRequest(BaseModel):
    username: str
    password: str

class ChangePasswordRequest(BaseModel):
    username: str
    currentPassword: str
    newPassword: str
    confirmPassword: str

class UserResponse(BaseModel):
    idUsuario: int
    username: str
    email: Optional[str] = None
    nombre: Optional[str] = None
    apellidoPaterno: Optional[str] = None
    apellidoMaterno: Optional[str] = None
    idRole: int
    nameRole: str
    status: int
    passwordExpired: bool = False
    daysSincePasswordUpdate: int = 0
    mustChangePassword: bool = False

class CreateUserRequest(BaseModel):
    username: str
    password: str
    email: Optional[str] = None
    nombre: Optional[str] = None
    apellidoPaterno: Optional[str] = None
    apellidoMaterno: Optional[str] = None
    idRole: int = 3
    mustChangePassword: Optional[bool] = False
    photoBase64: Optional[str] = None

class UpdateUserRequest(BaseModel):
    email: Optional[str] = None
    nombre: Optional[str] = None
    apellidoPaterno: Optional[str] = None
    apellidoMaterno: Optional[str] = None
    idRole: Optional[int] = None
    status: Optional[int] = None
    mustChangePassword: Optional[bool] = None
    newPassword: Optional[str] = None

class RoleResponse(BaseModel):
    idRole: int
    nameRole: str
    description: Optional[str] = None

class AdminUserItem(BaseModel):
    idUsuario: int
    username: str
    email: Optional[str] = None
    nombre: Optional[str] = None
    apellidoPaterno: Optional[str] = None
    apellidoMaterno: Optional[str] = None
    nombreCompleto: str
    idRole: int
    nameRole: str
    status: int
    mustChangePassword: bool = False
    createdAt: Optional[str] = None
    cuentasCount: int = 0

class AvatarUploadRequest(BaseModel):
    photoBase64: Optional[str] = None # Si es None o vacío, restablece al icono de ajedrez según rol

class UsuarioComboItem(BaseModel):
    """DTO liviano para el combo selector de usuarios en el dashboard."""
    idUsuario: int
    nombreCompleto: str
    username: Optional[str] = None
    idRole: Optional[int] = None
    nameRole: Optional[str] = None

class MenuResponse(BaseModel):
    idMenu: int
    nameMenu: str
    url: str
    icon: Optional[str] = None
    parentId: Optional[int] = None

class ActionResponse(BaseModel):
    success: bool
    message: str
    user: Optional[UserResponse] = None

@router.post("/login", response_model=UserResponse)
def login(payload: LoginRequest, db: Session = Depends(get_db)):
    """
    Endpoint institucional para validación de credenciales.
    Verifica el hash SHA-256 en la base de datos, valida expiración periódica (cada 4 meses / 120 días)
    y retorna el perfil seguro con el estatus de vigencia de la clave.
    """
    logger.info(f"Intento de inicio de sesión institucional para el usuario: {payload.username}")
    
    # 1. Buscar usuario
    usuario = db.query(Usuario).filter(Usuario.username == payload.username).first()
    if not usuario:
        logger.warning(f"Usuario no encontrado: {payload.username}")
        raise HTTPException(status_code=401, detail="Credenciales incorrectas o usuario no registrado")
    
    # 2. Verificar estado activo
    if usuario.status != 1:
        logger.warning(f"Intento de ingreso con usuario inactivo: {payload.username}")
        raise HTTPException(status_code=403, detail="Esta cuenta se encuentra desactivada temporalmente")
        
    # 3. Validar contraseña
    if not verifyPassword(payload.password, usuario.passwordHash):
        logger.warning(f"Contraseña incorrecta para el usuario: {payload.username}")
        raise HTTPException(status_code=401, detail="Credenciales incorrectas")
    
    # 4. Obtener nombre del rol
    roleInfo = db.query(Role).filter(Role.idRole == usuario.idRole).first()
    nameRole = roleInfo.nameRole if roleInfo else "Desconocido"
    
    # 5. Evaluar expiración periódica de la clave (cada 120 días / 4 meses) o cambio forzado
    passExpired = isPasswordExpired(usuario.passwordUpdatedAt, maxDays=120) or bool(usuario.mustChangePassword)
    daysSinceUpdate = getDaysSincePasswordUpdate(usuario.passwordUpdatedAt)
    
    logger.info(f"Autenticación exitosa. Usuario: {payload.username}, Rol: {nameRole}, Clave Expirada: {passExpired} (hace {daysSinceUpdate} días)")
    
    return UserResponse(
        idUsuario=usuario.idUsuario,
        username=usuario.username,
        email=usuario.email,
        nombre=usuario.nombre,
        apellidoPaterno=usuario.apellidoPaterno,
        apellidoMaterno=usuario.apellidoMaterno,
        idRole=usuario.idRole,
        nameRole=nameRole,
        status=usuario.status,
        passwordExpired=passExpired,
        daysSincePasswordUpdate=daysSinceUpdate,
        mustChangePassword=bool(usuario.mustChangePassword)
    )

@router.post("/change-password", response_model=ActionResponse)
def changePassword(payload: ChangePasswordRequest, db: Session = Depends(get_db)):
    """
    Endpoint institucional para cambio seguro de contraseña.
    Valida:
    1. Que la contraseña actual coincida con el hash en base de datos.
    2. Que la nueva contraseña y su confirmación sean idénticas.
    3. Que la nueva contraseña sea diferente a la contraseña actual.
    4. Que la nueva contraseña cumpla los 4 requisitos de complejidad:
       - Mínimo 8 caracteres.
       - Al menos 1 número.
       - Mayúsculas y minúsculas.
       - Al menos 1 símbolo especial válido.
    5. Actualiza el hash SHA-256, actualiza passwordUpdatedAt al timestamp actual y limpia mustChangePassword.
    """
    logger.info(f"Solicitud de cambio de contraseña para usuario: {payload.username}")
    
    # 1. Buscar usuario
    usuario = db.query(Usuario).filter(Usuario.username == payload.username).first()
    if not usuario:
        logger.warning(f"Usuario no encontrado para cambio de clave: {payload.username}")
        raise HTTPException(status_code=404, detail="Usuario no encontrado")
        
    if usuario.status != 1:
        raise HTTPException(status_code=403, detail="La cuenta se encuentra desactivada")
        
    # 2. Validar contraseña actual
    if not verifyPassword(payload.currentPassword, usuario.passwordHash):
        logger.warning(f"Contraseña actual incorrecta para usuario: {payload.username}")
        raise HTTPException(status_code=400, detail="La contraseña actual ingresada es incorrecta.")
        
    # 3. Validar confirmación
    if payload.newPassword != payload.confirmPassword:
        raise HTTPException(status_code=400, detail="La nueva contraseña y su confirmación no coinciden.")
        
    # 4. Validar que no sea igual a la actual
    if payload.newPassword == payload.currentPassword:
        raise HTTPException(status_code=400, detail="La nueva contraseña debe ser diferente a la contraseña actual.")
        
    # 5. Validar política estricta de complejidad
    isValid, errorMsg = validatePasswordPolicy(payload.newPassword)
    if not isValid:
        logger.warning(f"Contraseña rechazada por política para {payload.username}: {errorMsg}")
        raise HTTPException(status_code=400, detail=errorMsg)
        
    # 6. Calcular nuevo hash SHA-256 y actualizar fecha
    newHash = calculateSha256(payload.newPassword)
    usuario.passwordHash = newHash
    usuario.passwordUpdatedAt = datetime.now()
    usuario.mustChangePassword = 0
    
    db.commit()
    db.refresh(usuario)
    
    roleInfo = db.query(Role).filter(Role.idRole == usuario.idRole).first()
    nameRole = roleInfo.nameRole if roleInfo else "Desconocido"
    
    logger.info(f"✅ Contraseña actualizada exitosamente para usuario: {payload.username}")
    
    userResp = UserResponse(
        idUsuario=usuario.idUsuario,
        username=usuario.username,
        email=usuario.email,
        nombre=usuario.nombre,
        apellidoPaterno=usuario.apellidoPaterno,
        apellidoMaterno=usuario.apellidoMaterno,
        idRole=usuario.idRole,
        nameRole=nameRole,
        status=usuario.status,
        passwordExpired=False,
        daysSincePasswordUpdate=0,
        mustChangePassword=False
    )
    
    return ActionResponse(
        success=True,
        message="Contraseña actualizada exitosamente.",
        user=userResp
    )

@router.get("/menu/{idRole}", response_model=List[MenuResponse])
def getMenuByRole(idRole: int, db: Session = Depends(get_db)):
    """
    Carga dinámicamente los menús autorizados para un rol específico.
    """
    logger.info(f"Cargando menús dinámicos autorizados para el rol ID: {idRole}")
    
    try:
        menusAutorizados = (
            db.query(Menu)
            .join(RoleMenu, Menu.idMenu == RoleMenu.idMenu)
            .filter(RoleMenu.idRole == idRole)
            .order_by(Menu.idMenu.asc())
            .all()
        )
        
        listaMenu = []
        for menu in menusAutorizados:
            listaMenu.append(
                MenuResponse(
                    idMenu=menu.idMenu,
                    nameMenu=menu.nameMenu,
                    url=menu.url,
                    icon=menu.icon,
                    parentId=menu.parentId
                )
            )
        return listaMenu
        
    except Exception as e:
        logger.error(f"Error cargando menús dinámicos para el rol {idRole}: {str(e)}")
        raise HTTPException(status_code=500, detail="Error interno al cargar la navegación")


@router.get("/usuarios", response_model=List[UsuarioComboItem])
def getUsuariosCombo(db: Session = Depends(get_db)):
    """
    Devuelve la lista de usuarios activos con nombre completo
    para el combo selector del dashboard (uso exclusivo del rol admin).
    """
    logger.info("Cargando lista de usuarios para combo del dashboard")
    try:
        usuarios = (
            db.query(Usuario, Role)
            .outerjoin(Role, Usuario.idRole == Role.idRole)
            .filter(Usuario.status == 1)
            .order_by(Usuario.apellidoPaterno.asc(), Usuario.nombre.asc())
            .all()
        )

        listaUsuarios = []
        for u, r in usuarios:
            partes = [p for p in [u.nombre, u.apellidoPaterno, u.apellidoMaterno] if p]
            nombreCompleto = " ".join(partes) if partes else u.username
            listaUsuarios.append(
                UsuarioComboItem(
                    idUsuario=u.idUsuario,
                    nombreCompleto=nombreCompleto,
                    username=u.username,
                    idRole=u.idRole,
                    nameRole=r.nameRole if r else None
                )
            )
        return listaUsuarios

    except Exception as e:
        logger.error(f"Error cargando usuarios para combo: {str(e)}")
        raise HTTPException(status_code=500, detail="Error interno al cargar la lista de usuarios")

@router.post("/usuarios", response_model=UserResponse)
def crearUsuario(payload: CreateUserRequest, db: Session = Depends(get_db)):
    """
    Crea un nuevo usuario corporativo.
    Genera automáticamente el archivo <username>.png en los directorios de imágenes.
    Si se adjunta una foto (photoBase64), se almacena dicha imagen.
    De lo contrario, se genera por defecto con el icono de ajedrez correspondiente:
      - Administrador (idRole=1): Alfil de ajedrez (Bishop ♝)
      - Analista (idRole=2):      Torre de ajedrez (Rook ♜)
      - Trader (idRole=3):        Caballo de ajedrez (Knight ♞)
    """
    import os
    import base64
    from backend.services.security_service import hashPassword
    from backend.services.avatarService import ensure_user_avatar, USER_AVATAR_DIRS

    clean_user = (payload.username or "").strip().lower()
    if not clean_user:
        raise HTTPException(status_code=400, detail="El nombre de usuario es obligatorio")

    existente = db.query(Usuario).filter(Usuario.username == clean_user).first()
    if existente:
        raise HTTPException(status_code=400, detail=f"El usuario '{clean_user}' ya existe")

    roleInfo = db.query(Role).filter(Role.idRole == payload.idRole).first()
    nameRole = roleInfo.nameRole if roleInfo else "Trader"

    now = datetime.now()
    new_user = Usuario(
        username=clean_user,
        passwordHash=hashPassword(payload.password),
        passwordUpdatedAt=now,
        mustChangePassword=1 if payload.mustChangePassword else 0,
        email=payload.email,
        nombre=payload.nombre,
        apellidoPaterno=payload.apellidoPaterno,
        apellidoMaterno=payload.apellidoMaterno,
        idRole=payload.idRole,
        status=1
    )
    db.add(new_user)
    db.commit()
    db.refresh(new_user)

    # Generación y almacenamiento de foto o avatar ajedrez
    if payload.photoBase64 and payload.photoBase64.strip():
        try:
            raw_b64 = payload.photoBase64.strip()
            if "," in raw_b64:
                raw_b64 = raw_b64.split(",")[1]
            img_data = base64.b64decode(raw_b64)
            for udir in USER_AVATAR_DIRS:
                os.makedirs(udir, exist_ok=True)
                with open(os.path.join(udir, f"{clean_user}.png"), "wb") as f:
                    f.write(img_data)
            logger.info(f"📸 [AVATAR] Foto personalizada guardada para {clean_user}.png")
        except Exception as e_img:
            logger.warning(f"Error procesando foto adjunta para {clean_user}: {e_img}. Usando icono ajedrez.")
            ensure_user_avatar(clean_user, nameRole, force=True)
    else:
        ensure_user_avatar(clean_user, nameRole, force=True)

    logger.info(f"✅ Usuario creado exitosamente: {clean_user} (Rol: {nameRole})")
    return UserResponse(
        idUsuario=new_user.idUsuario,
        username=new_user.username,
        email=new_user.email,
        nombre=new_user.nombre,
        apellidoPaterno=new_user.apellidoPaterno,
        apellidoMaterno=new_user.apellidoMaterno,
        idRole=new_user.idRole,
        nameRole=nameRole,
        status=new_user.status,
        passwordExpired=False,
        daysSincePasswordUpdate=0,
        mustChangePassword=False
    )

@router.post("/usuarios/{username}/avatar", response_model=ActionResponse)
def actualizarAvatarUsuario(username: str, payload: AvatarUploadRequest, db: Session = Depends(get_db)):
    """
    Actualiza la foto del usuario o la restablece al icono de ajedrez según su rol.
    """
    import os
    import base64
    from backend.services.avatarService import ensure_user_avatar, USER_AVATAR_DIRS

    clean_user = username.strip().lower()
    usuario = db.query(Usuario).filter(Usuario.username == clean_user).first()
    if not usuario:
        raise HTTPException(status_code=404, detail="Usuario no encontrado")

    roleInfo = db.query(Role).filter(Role.idRole == usuario.idRole).first()
    nameRole = roleInfo.nameRole if roleInfo else "Trader"

    if payload.photoBase64 and payload.photoBase64.strip():
        try:
            raw_b64 = payload.photoBase64.strip()
            if "," in raw_b64:
                raw_b64 = raw_b64.split(",")[1]
            img_data = base64.b64decode(raw_b64)
            for udir in USER_AVATAR_DIRS:
                os.makedirs(udir, exist_ok=True)
                with open(os.path.join(udir, f"{clean_user}.png"), "wb") as f:
                    f.write(img_data)
            return ActionResponse(success=True, message=f"Foto personalizada actualizada para {clean_user}.png")
        except Exception as e_img:
            raise HTTPException(status_code=400, detail=f"Error procesando imagen: {e_img}")
    else:
        ensure_user_avatar(clean_user, nameRole, force=True)
        return ActionResponse(success=True, message=f"Avatar restablecido al icono de ajedrez ({nameRole}) para {clean_user}.png")


@router.get("/roles", response_model=List[RoleResponse])
def getRoles(db: Session = Depends(get_db)):
    """Devuelve el catálogo de roles disponibles para administración de usuarios."""
    roles = db.query(Role).order_by(Role.idRole.asc()).all()
    return [
        RoleResponse(idRole=r.idRole, nameRole=r.nameRole, description=r.description)
        for r in roles
    ]


@router.get("/usuarios/admin", response_model=List[AdminUserItem])
def getUsuariosAdmin(db: Session = Depends(get_db)):
    """Devuelve todos los usuarios (activos e inactivos) para la pantalla de Alta y Gestión de Usuarios."""
    from sqlalchemy import text as sa_text
    try:
        rows = (
            db.query(Usuario, Role)
            .outerjoin(Role, Usuario.idRole == Role.idRole)
            .order_by(Usuario.idUsuario.asc())
            .all()
        )
        counts_rows = db.execute(sa_text("SELECT idUsuario, COUNT(*) AS cnt FROM usuarioCuenta GROUP BY idUsuario")).fetchall()
        counts_map = {int(r[0]): int(r[1]) for r in counts_rows}
        created_rows = db.execute(sa_text("SELECT idUsuario, createdAt FROM usuario")).fetchall()
        created_map = {int(r[0]): (r[1].strftime("%Y-%m-%d %H:%M") if r[1] else "") for r in created_rows}

        result: List[AdminUserItem] = []
        for u, r in rows:
            partes = [p for p in [u.nombre, u.apellidoPaterno, u.apellidoMaterno] if p]
            nombreCompleto = " ".join(partes) if partes else u.username
            createdStr = created_map.get(u.idUsuario, "")
            result.append(
                AdminUserItem(
                    idUsuario=u.idUsuario,
                    username=u.username,
                    email=u.email,
                    nombre=u.nombre,
                    apellidoPaterno=u.apellidoPaterno,
                    apellidoMaterno=u.apellidoMaterno,
                    nombreCompleto=nombreCompleto,
                    idRole=u.idRole,
                    nameRole=r.nameRole if r else "Trader",
                    status=int(u.status) if u.status is not None else 1,
                    mustChangePassword=bool(u.mustChangePassword),
                    createdAt=createdStr,
                    cuentasCount=counts_map.get(u.idUsuario, 0)
                )
            )
        return result
    except Exception as e:
        logger.error(f"Error cargando usuarios admin: {e}")
        raise HTTPException(status_code=500, detail="Error interno al cargar usuarios")


@router.put("/usuarios/{idUsuario}", response_model=ActionResponse)
def actualizarUsuario(idUsuario: int, payload: UpdateUserRequest, db: Session = Depends(get_db)):
    """Actualiza datos, rol, estatus y/o contraseña de un usuario existente."""
    from backend.services.security_service import hashPassword
    usuario = db.query(Usuario).filter(Usuario.idUsuario == idUsuario).first()
    if not usuario:
        raise HTTPException(status_code=404, detail="Usuario no encontrado")

    if payload.email is not None:
        usuario.email = payload.email.strip() or None
    if payload.nombre is not None:
        usuario.nombre = payload.nombre.strip() or None
    if payload.apellidoPaterno is not None:
        usuario.apellidoPaterno = payload.apellidoPaterno.strip() or None
    if payload.apellidoMaterno is not None:
        usuario.apellidoMaterno = payload.apellidoMaterno.strip() or None
    if payload.idRole is not None:
        roleCheck = db.query(Role).filter(Role.idRole == payload.idRole).first()
        if not roleCheck:
            raise HTTPException(status_code=400, detail="Rol inválido")
        usuario.idRole = payload.idRole
    if payload.status is not None:
        usuario.status = 1 if int(payload.status) == 1 else 0
    if payload.mustChangePassword is not None:
        usuario.mustChangePassword = 1 if payload.mustChangePassword else 0
    if payload.newPassword and payload.newPassword.strip():
        usuario.passwordHash = hashPassword(payload.newPassword.strip())
        usuario.passwordUpdatedAt = datetime.now()

    db.commit()
    db.refresh(usuario)
    roleInfo = db.query(Role).filter(Role.idRole == usuario.idRole).first()
    nameRole = roleInfo.nameRole if roleInfo else "Trader"
    logger.info(f"✅ Usuario #{usuario.idUsuario} ({usuario.username}) actualizado (Rol={nameRole}, Status={usuario.status})")
    return ActionResponse(
        success=True,
        message=f"Usuario '{usuario.username}' actualizado correctamente",
        user=UserResponse(
            idUsuario=usuario.idUsuario,
            username=usuario.username,
            email=usuario.email,
            nombre=usuario.nombre,
            apellidoPaterno=usuario.apellidoPaterno,
            apellidoMaterno=usuario.apellidoMaterno,
            idRole=usuario.idRole,
            nameRole=nameRole,
            status=int(usuario.status) if usuario.status is not None else 1,
            passwordExpired=False,
            daysSincePasswordUpdate=0,
            mustChangePassword=bool(usuario.mustChangePassword)
        )
    )
