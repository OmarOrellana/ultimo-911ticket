import os
import socket
import datetime
from typing import List
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, Request, HTTPException, Depends
from fastapi.responses import HTMLResponse, JSONResponse
from pydantic import BaseModel
from sqlalchemy import create_engine, Column, Integer, String, DateTime
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import sessionmaker, Session
import uvicorn

# ---------------------------------------------------------
# 1. Configuración de Base de Datos SQLite y SQLAlchemy (IT Desk)
# ---------------------------------------------------------
# Localización absoluta de la base de datos dentro del directorio 'backend'
BACKEND_DIR = os.path.dirname(os.path.abspath(__file__))
DATABASE_URL = f"sqlite:///{os.path.join(BACKEND_DIR, 'it_support_tickets.db')}"

engine = create_engine(
    DATABASE_URL, connect_args={"check_same_thread": False}
)
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)
Base = declarative_base()

class Ticket(Base):
    __tablename__ = "tickets"
    id = Column(Integer, primary_key=True, index=True)
    user_requesting = Column(String)  # usuariosolicitando
    problem_type = Column(String, index=True)  # tipodeproblema
    problem_description = Column(String)  # descripciondeproblema
    urgency = Column(String)  # urgencia (Baja, Media, Alta, Crítica)
    status = Column(String, default="Pendiente")  # Pendiente, En Proceso, Resuelto, Archivado
    attended_by = Column(String, nullable=True)  # Técnico que atendió el ticket
    created_at = Column(DateTime, default=datetime.datetime.utcnow)

    def to_dict(self):
        return {
            "id": self.id,
            "idticket": f"TK-{self.id:04d}",  # Formato visual de Ticket ID (TK-0001)
            "user_requesting": self.user_requesting,
            "problem_type": self.problem_type,
            "problem_description": self.problem_description,
            "urgency": self.urgency,
            "status": self.status,
            "attended_by": self.attended_by if self.attended_by else "",
            "created_at": self.created_at.strftime("%Y-%m-%d %H:%M:%S")
        }

class User(Base):
    __tablename__ = "users"
    id = Column(Integer, primary_key=True, index=True)
    name = Column(String, unique=True, index=True)
    status = Column(String, default="Activo")  # "Activo" o "Desactivado"

    def to_dict(self):
        return {
            "id": self.id,
            "name": self.name,
            "status": self.status
        }

# Creamos las tablas si no existen
Base.metadata.create_all(bind=engine)

# Migración de Base de Datos para agregar la columna 'attended_by' si no existe
try:
    with engine.connect() as conn:
        from sqlalchemy import text
        # Consultamos la info de las columnas de la tabla 'tickets'
        cursor = conn.execute(text("PRAGMA table_info(tickets)"))
        columns = [row[1] for row in cursor.fetchall()]
        if "attended_by" not in columns:
            conn.execute(text("ALTER TABLE tickets ADD COLUMN attended_by VARCHAR"))
            print(" [*] Migración: Columna 'attended_by' agregada exitosamente a la tabla 'tickets'.")
except Exception as e:
    print(f" [!] Error al ejecutar migración de base de datos: {e}")

# Poblamos la tabla de usuarios por defecto si está vacía al iniciar
db = SessionLocal()
try:
    if db.query(User).count() == 0:
        default_users = ["Operador Central 01", "Supervisor TI", "Técnico Soporte A"]
        for name in default_users:
            db.add(User(name=name, status="Activo"))
        db.commit()
finally:
    db.close()

# ---------------------------------------------------------
# 2. Configuración de FastAPI y Esquemas Pydantic
# ---------------------------------------------------------
app = FastAPI(
    title="IT Support Desk Command Center",
    description="Sistema de Despacho y Gestión de Tickets de TI en Tiempo Real"
)

class TicketCreate(BaseModel):
    user_requesting: str
    problem_type: str
    problem_description: str
    urgency: str

class StatusUpdate(BaseModel):
    status: str
    operator: str = None

class UserCreate(BaseModel):
    name: str

class UserUpdate(BaseModel):
    name: str
    status: str

# Inyección de dependencia para base de datos
def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()

# ---------------------------------------------------------
# 3. Connection Manager para WebSockets
# ---------------------------------------------------------
class ConnectionManager:
    def __init__(self):
        self.active_connections: List[WebSocket] = []

    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        self.active_connections.append(websocket)

    def disconnect(self, websocket: WebSocket):
        if websocket in self.active_connections:
            self.active_connections.remove(websocket)

    async def broadcast(self, message: dict):
        for connection in self.active_connections:
            try:
                await connection.send_json(message)
            except Exception:
                pass

manager = ConnectionManager()

# ---------------------------------------------------------
# 4. Endpoints de la API
# ---------------------------------------------------------

# Crear un nuevo ticket de TI
@app.post("/api/tickets")
async def create_ticket(ticket_data: TicketCreate, db: Session = Depends(get_db)):
    try:
        new_ticket = Ticket(
            user_requesting=ticket_data.user_requesting,
            problem_type=ticket_data.problem_type,
            problem_description=ticket_data.problem_description,
            urgency=ticket_data.urgency,
            status="Pendiente"
        )
        db.add(new_ticket)
        db.commit()
        db.refresh(new_ticket)

        ticket_dict = new_ticket.to_dict()
        await manager.broadcast({
            "type": "new_ticket",
            "ticket": ticket_dict
        })

        return JSONResponse(status_code=201, content={"success": True, "ticket": ticket_dict})
    except Exception as e:
        db.rollback()
        raise HTTPException(status_code=500, detail=str(e))

# Obtener todos los tickets (excluyendo archivados para mantener la consola limpia)
@app.get("/api/tickets")
def get_tickets(db: Session = Depends(get_db)):
    tickets = db.query(Ticket).filter(Ticket.status != "Archivado").order_by(Ticket.created_at.desc()).all()
    return [t.to_dict() for t in tickets]

# Obtener todos los tickets archivados
@app.get("/api/tickets/archived")
def get_archived_tickets(db: Session = Depends(get_db)):
    tickets = db.query(Ticket).filter(Ticket.status == "Archivado").order_by(Ticket.created_at.desc()).all()
    return [t.to_dict() for t in tickets]

# Actualizar el estado de un ticket
@app.patch("/api/tickets/{ticket_id}/status")
async def update_ticket_status(ticket_id: int, status_update: StatusUpdate, db: Session = Depends(get_db)):
    ticket = db.query(Ticket).filter(Ticket.id == ticket_id).first()
    if not ticket:
        raise HTTPException(status_code=404, detail="Ticket no encontrado")

    if status_update.status not in ["Pendiente", "En Proceso", "Resuelto", "Archivado"]:
        raise HTTPException(status_code=400, detail="Estado inválido")

    try:
        ticket.status = status_update.status
        if status_update.operator:
            ticket.attended_by = status_update.operator
        db.commit()
        db.refresh(ticket)

        ticket_dict = ticket.to_dict()
        await manager.broadcast({
            "type": "status_update",
            "ticket": ticket_dict
        })

        return {"success": True, "ticket": ticket_dict}
    except Exception as e:
        db.rollback()
        raise HTTPException(status_code=500, detail=str(e))

# Archivar todos los tickets con estado "Resuelto" (para limpiar la consola)
@app.post("/api/tickets/archive-resolved")
async def archive_resolved_tickets(db: Session = Depends(get_db)):
    try:
        resolved_tickets = db.query(Ticket).filter(Ticket.status == "Resuelto").all()
        for ticket in resolved_tickets:
            ticket.status = "Archivado"
        db.commit()

        # Avisar a todos los clientes que se ha limpiado la consola de resueltos
        await manager.broadcast({
            "type": "bulk_archive"
        })

        return {"success": True, "archived_count": len(resolved_tickets)}
    except Exception as e:
        db.rollback()
        raise HTTPException(status_code=500, detail=str(e))

# Endpoint WebSocket para los administradores
@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await manager.connect(websocket)
    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        manager.disconnect(websocket)

# ---------------------------------------------------------
# 4.5. Endpoints de Usuarios / Operadores
# ---------------------------------------------------------

# Obtener todos los usuarios activos (para el dropdown inicial)
@app.get("/api/users/active")
def get_active_users(db: Session = Depends(get_db)):
    users = db.query(User).filter(User.status == "Activo").all()
    return [u.to_dict() for u in users]

# Obtener todos los usuarios (para la gestión en admin)
@app.get("/api/users")
def get_all_users(db: Session = Depends(get_db)):
    users = db.query(User).order_by(User.id.asc()).all()
    return [u.to_dict() for u in users]

# Crear un nuevo usuario
@app.post("/api/users")
def create_user(user_data: UserCreate, db: Session = Depends(get_db)):
    # Verificar si ya existe un usuario con ese nombre
    existing = db.query(User).filter(User.name == user_data.name).first()
    if existing:
        raise HTTPException(status_code=400, detail="Ya existe un operador con este nombre.")

    try:
        new_user = User(name=user_data.name, status="Activo")
        db.add(new_user)
        db.commit()
        db.refresh(new_user)
        return new_user.to_dict()
    except Exception as e:
        db.rollback()
        raise HTTPException(status_code=500, detail=str(e))

# Editar el nombre o estado de un usuario
@app.put("/api/users/{user_id}")
def update_user(user_id: int, user_data: UserUpdate, db: Session = Depends(get_db)):
    user = db.query(User).filter(User.id == user_id).first()
    if not user:
        raise HTTPException(status_code=404, detail="Operador no encontrado")

    # Verificar si el nuevo nombre ya está ocupado por otro id
    existing = db.query(User).filter(User.name == user_data.name, User.id != user_id).first()
    if existing:
        raise HTTPException(status_code=400, detail="Ya existe otro operador con este nombre.")

    try:
        user.name = user_data.name
        user.status = user_data.status
        db.commit()
        db.refresh(user)
        return user.to_dict()
    except Exception as e:
        db.rollback()
        raise HTTPException(status_code=500, detail=str(e))

# Cambiar el estado de un usuario (eliminar/desactivar)
@app.patch("/api/users/{user_id}/status")
def toggle_user_status(user_id: int, db: Session = Depends(get_db)):
    user = db.query(User).filter(User.id == user_id).first()
    if not user:
        raise HTTPException(status_code=404, detail="Operador no encontrado")

    try:
        user.status = "Desactivado" if user.status == "Activo" else "Activo"
        db.commit()
        db.refresh(user)
        return user.to_dict()
    except Exception as e:
        db.rollback()
        raise HTTPException(status_code=500, detail=str(e))

# ---------------------------------------------------------
# 5. Carga Dinámica de Plantillas e Interfaces (Frontend Split)
# ---------------------------------------------------------
FRONTEND_DIR = os.path.join(os.path.dirname(BACKEND_DIR), "frontend")

@app.get("/ticket", response_class=HTMLResponse)
def get_ticket_page():
    filepath = os.path.join(FRONTEND_DIR, "ticket.html")
    try:
        with open(filepath, "r", encoding="utf-8") as f:
            content = f.read()
        return HTMLResponse(content=content)
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"No se pudo cargar ticket.html: {str(e)}")

@app.get("/admin", response_class=HTMLResponse)
def get_admin_page():
    filepath = os.path.join(FRONTEND_DIR, "admin.html")
    try:
        with open(filepath, "r", encoding="utf-8") as f:
            content = f.read()
        return HTMLResponse(content=content)
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"No se pudo cargar admin.html: {str(e)}")

@app.get("/", response_class=HTMLResponse)
def redirect_root():
    return get_ticket_page()

# ---------------------------------------------------------
# 6. Arranque del Servidor Autodetectando la IP Local
# ---------------------------------------------------------
if __name__ == "__main__":
    # Función para autodetectar todas las IPs locales IPv4 activas de la máquina
    def get_all_local_ips():
        ips = []
        try:
            # 1. Método principal: Consultar nombre de host y sus interfaces asociadas
            hostname = socket.gethostname()
            for ip in socket.gethostbyname_ex(hostname)[2]:
                if not ip.startswith("127.") and not ip.startswith("169.254"):
                    ips.append(ip)
        except Exception:
            pass

        try:
            # 2. Respaldo: Consultar información de direcciones
            for info in socket.getaddrinfo(socket.gethostname(), None):
                ip = info[4][0]
                if isinstance(ip, str) and "." in ip and not ip.startswith("127.") and not ip.startswith("169.254") and ip not in ips:
                    ips.append(ip)
        except Exception:
            pass

        try:
            # 3. Respaldo activo: Simular conexión de salida UDP a un DNS público
            s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            s.connect(("8.8.8.8", 80))
            active_ip = s.getsockname()[0]
            s.close()
            if active_ip not in ips and not active_ip.startswith("127."):
                ips.append(active_ip)
        except Exception:
            pass

        if not ips:
            ips.append("127.0.0.1")

        return sorted(list(set(ips)))

    local_ips = get_all_local_ips()
    server_port = 8014

    print("\n" + "="*80)
    print(" [SISTEMA] SISTEMA DE SOPORTE DE TI (HELP DESK) INICIADO CORRECTAMENTE")
    print("="*80)
    print(f" [+] Servidor central escuchando en todas las interfaces (0.0.0.0).")
    print(f" [*] Base de datos SQLite unificada: 'it_support_tickets.db'")
    print(f" [*] Puerto de escucha unificado: {server_port}")
    print("\n >>> ACCESO EN ESTA COMPUTADORA (LOCAL) <<<")
    print(f" [Local] Creacion de Tickets (Local): http://localhost:{server_port}/ticket")
    print(f" [Local] Consola de Administracion (Local): http://localhost:{server_port}/admin")
    print("\n >>> ENLACES DE ACCESO DESDE OTROS EQUIPOS (LAN) <<<")
    for ip in local_ips:
        subnet = ip.rsplit(".", 1)[0]
        print(f" [Red] En el segmento de red ({subnet}.x):")
        print(f"    [Ticket] Creacion de Tickets: http://{ip}:{server_port}/ticket")
        print(f"    [Admin]  Consola de Administracion: http://{ip}:{server_port}/admin")
        print("-" * 50)
    print("="*80 + "\n")

    # Al escuchar en "0.0.0.0", el servidor acepta y unifica peticiones de cualquier
    # subred que llegue a las interfaces físicas de la computadora (e.g. 153.x y 154.x).
    uvicorn.run(app, host="0.0.0.0", port=server_port)
