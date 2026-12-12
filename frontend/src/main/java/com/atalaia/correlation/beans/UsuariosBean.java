package com.atalaia.correlation.beans;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.Getter;
import lombok.Setter;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.RestTemplate;

import javax.faces.application.FacesMessage;
import javax.faces.context.FacesContext;
import javax.faces.model.SelectItem;
import javax.faces.view.ViewScoped;
import javax.inject.Inject;
import javax.inject.Named;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

@Named("usuariosBean")
@ViewScoped
@Getter
@Setter
@Slf4j
public class UsuariosBean implements Serializable {

    private static final long serialVersionUID = 1L;
    private static final String BACKEND_API_URL = "http://127.0.0.1:8004/api/v1";

    @Inject
    private SecurityBean securityBean;

    private List<UsuarioAdminDto> usuarios = new ArrayList<>();
    private List<SelectItem> rolesCombo = new ArrayList<>();

    // Estado del diálogo modal (Alta / Edición)
    private boolean editMode = false;
    private Integer formIdUsuario;
    private String formUsername;
    private String formNombre;
    private String formApellidoPaterno;
    private String formApellidoMaterno;
    private String formEmail;
    private Integer formIdRole = 3;
    private Integer formStatus = 1;
    private boolean formMustChangePassword = false;
    private String formPassword;
    private String formConfirmPassword;

    public void init() {
        if (securityBean == null || !securityBean.isAdmin()) {
            return;
        }
        loadRoles();
        loadUsuarios();
    }

    public void loadRoles() {
        this.rolesCombo = new ArrayList<>();
        try {
            RestTemplate rt = new RestTemplate();
            JsonNode arr = rt.getForObject(BACKEND_API_URL + "/auth/roles", JsonNode.class);
            if (arr != null && arr.isArray()) {
                for (JsonNode n : arr) {
                    int id = n.path("idRole").asInt();
                    String name = n.path("nameRole").asText("Trader");
                    this.rolesCombo.add(new SelectItem(id, name));
                }
            }
        } catch (Exception e) {
            log.warn("No se pudieron cargar los roles desde backend: {}", e.getMessage());
            this.rolesCombo.add(new SelectItem(1, "Administrador"));
            this.rolesCombo.add(new SelectItem(2, "Analista"));
            this.rolesCombo.add(new SelectItem(3, "Trader"));
        }
    }

    public void loadUsuarios() {
        this.usuarios = new ArrayList<>();
        try {
            RestTemplate rt = new RestTemplate();
            JsonNode arr = rt.getForObject(BACKEND_API_URL + "/auth/usuarios/admin", JsonNode.class);
            if (arr != null && arr.isArray()) {
                for (JsonNode n : arr) {
                    UsuarioAdminDto dto = new UsuarioAdminDto();
                    dto.setIdUsuario(n.path("idUsuario").asInt());
                    dto.setUsername(n.path("username").asText(""));
                    dto.setEmail(n.path("email").isNull() ? "" : n.path("email").asText(""));
                    dto.setNombre(n.path("nombre").isNull() ? "" : n.path("nombre").asText(""));
                    dto.setApellidoPaterno(n.path("apellidoPaterno").isNull() ? "" : n.path("apellidoPaterno").asText(""));
                    dto.setApellidoMaterno(n.path("apellidoMaterno").isNull() ? "" : n.path("apellidoMaterno").asText(""));
                    dto.setNombreCompleto(n.path("nombreCompleto").asText(dto.getUsername()));
                    dto.setIdRole(n.path("idRole").asInt(3));
                    dto.setNameRole(n.path("nameRole").asText("Trader"));
                    dto.setStatus(n.path("status").asInt(1));
                    dto.setMustChangePassword(n.path("mustChangePassword").asBoolean(false));
                    dto.setCreatedAt(n.path("createdAt").asText(""));
                    dto.setCuentasCount(n.path("cuentasCount").asInt(0));
                    this.usuarios.add(dto);
                }
            }
        } catch (Exception e) {
            log.error("Error cargando lista de usuarios: {}", e.getMessage());
            addMsg(FacesMessage.SEVERITY_ERROR, "Error", "No se pudo cargar la lista de usuarios.");
        }
    }

    public void prepararNuevoUsuario() {
        this.editMode = false;
        this.formIdUsuario = null;
        this.formUsername = "";
        this.formNombre = "";
        this.formApellidoPaterno = "";
        this.formApellidoMaterno = "";
        this.formEmail = "";
        this.formIdRole = 3;
        this.formStatus = 1;
        this.formMustChangePassword = false;
        this.formPassword = "";
        this.formConfirmPassword = "";
    }

    public void prepararEditarUsuario(UsuarioAdminDto u) {
        if (u == null) return;
        this.editMode = true;
        this.formIdUsuario = u.getIdUsuario();
        this.formUsername = u.getUsername();
        this.formNombre = u.getNombre();
        this.formApellidoPaterno = u.getApellidoPaterno();
        this.formApellidoMaterno = u.getApellidoMaterno();
        this.formEmail = u.getEmail();
        this.formIdRole = u.getIdRole();
        this.formStatus = u.getStatus();
        this.formMustChangePassword = u.isMustChangePassword();
        this.formPassword = "";
        this.formConfirmPassword = "";
    }

    public void guardarUsuario() {
        if (securityBean == null || !securityBean.isAdmin()) {
            addMsg(FacesMessage.SEVERITY_ERROR, "Acceso Denegado", "Solo el Administrador puede gestionar usuarios.");
            return;
        }
        String cleanUser = formUsername != null ? formUsername.trim().toLowerCase() : "";
        if (!editMode) {
            if (cleanUser.isEmpty() || cleanUser.contains(" ")) {
                addMsg(FacesMessage.SEVERITY_WARN, "Validación", "El nombre de usuario es obligatorio y no debe contener espacios.");
                FacesContext.getCurrentInstance().validationFailed();
                return;
            }
            if (formPassword == null || formPassword.trim().length() < 6) {
                addMsg(FacesMessage.SEVERITY_WARN, "Validación", "La contraseña debe tener al menos 6 caracteres.");
                FacesContext.getCurrentInstance().validationFailed();
                return;
            }
            if (!formPassword.equals(formConfirmPassword)) {
                addMsg(FacesMessage.SEVERITY_WARN, "Validación", "La contraseña y su confirmación no coinciden.");
                FacesContext.getCurrentInstance().validationFailed();
                return;
            }
        } else if (formPassword != null && !formPassword.trim().isEmpty()) {
            if (formPassword.trim().length() < 6) {
                addMsg(FacesMessage.SEVERITY_WARN, "Validación", "La nueva contraseña debe tener al menos 6 caracteres.");
                FacesContext.getCurrentInstance().validationFailed();
                return;
            }
            if (!formPassword.equals(formConfirmPassword)) {
                addMsg(FacesMessage.SEVERITY_WARN, "Validación", "La nueva contraseña y su confirmación no coinciden.");
                FacesContext.getCurrentInstance().validationFailed();
                return;
            }
        }

        if (formNombre == null || formNombre.trim().isEmpty()) {
            addMsg(FacesMessage.SEVERITY_WARN, "Validación", "El nombre es obligatorio.");
            FacesContext.getCurrentInstance().validationFailed();
            return;
        }

        try {
            RestTemplate rt = new RestTemplate();
            HttpHeaders headers = new HttpHeaders();
            headers.setContentType(MediaType.APPLICATION_JSON);

            Map<String, Object> payload = new HashMap<>();
            payload.put("nombre", formNombre.trim());
            payload.put("apellidoPaterno", formApellidoPaterno != null ? formApellidoPaterno.trim() : "");
            payload.put("apellidoMaterno", formApellidoMaterno != null ? formApellidoMaterno.trim() : "");
            payload.put("email", formEmail != null ? formEmail.trim() : "");
            payload.put("idRole", formIdRole != null ? formIdRole : 3);
            payload.put("mustChangePassword", formMustChangePassword);

            if (!editMode) {
                payload.put("username", cleanUser);
                payload.put("password", formPassword.trim());
                HttpEntity<Map<String, Object>> req = new HttpEntity<>(payload, headers);
                rt.postForEntity(BACKEND_API_URL + "/auth/usuarios", req, String.class);
                addMsg(FacesMessage.SEVERITY_INFO, "Usuario Creado", "El usuario '" + cleanUser + "' se registró correctamente.");
            } else {
                payload.put("status", formStatus != null ? formStatus : 1);
                if (formPassword != null && !formPassword.trim().isEmpty()) {
                    payload.put("newPassword", formPassword.trim());
                }
                HttpEntity<Map<String, Object>> req = new HttpEntity<>(payload, headers);
                rt.exchange(BACKEND_API_URL + "/auth/usuarios/" + formIdUsuario, HttpMethod.PUT, req, String.class);
                addMsg(FacesMessage.SEVERITY_INFO, "Usuario Actualizado", "Se guardaron los cambios para '" + formUsername + "'.");
            }

            loadUsuarios();
            if (securityBean != null) {
                try {
                    securityBean.loadUsuariosCombo();
                } catch (Exception ignored) {}
            }
        } catch (HttpClientErrorException hex) {
            String detail = extractErrorDetail(hex.getResponseBodyAsString());
            addMsg(FacesMessage.SEVERITY_ERROR, "Error al guardar", detail);
            FacesContext.getCurrentInstance().validationFailed();
        } catch (Exception e) {
            log.error("Error guardando usuario: {}", e.getMessage());
            addMsg(FacesMessage.SEVERITY_ERROR, "Error", "No se pudo guardar el usuario: " + e.getMessage());
            FacesContext.getCurrentInstance().validationFailed();
        }
    }

    public void toggleStatusUsuario(UsuarioAdminDto u) {
        if (u == null || securityBean == null || !securityBean.isAdmin()) return;
        if (securityBean.getIdUsuario() != null && securityBean.getIdUsuario().equals(u.getIdUsuario())) {
            addMsg(FacesMessage.SEVERITY_WARN, "Acción no permitida", "No puedes desactivar tu propio usuario en sesión.");
            return;
        }
        int nuevoStatus = (u.getStatus() == 1) ? 0 : 1;
        try {
            RestTemplate rt = new RestTemplate();
            HttpHeaders headers = new HttpHeaders();
            headers.setContentType(MediaType.APPLICATION_JSON);
            Map<String, Object> payload = new HashMap<>();
            payload.put("status", nuevoStatus);
            HttpEntity<Map<String, Object>> req = new HttpEntity<>(payload, headers);
            ResponseEntity<String> resp = rt.exchange(
                BACKEND_API_URL + "/auth/usuarios/" + u.getIdUsuario(), HttpMethod.PUT, req, String.class
            );
            if (resp.getStatusCode().is2xxSuccessful()) {
                loadUsuarios();
                addMsg(FacesMessage.SEVERITY_INFO,
                    nuevoStatus == 1 ? "Usuario Activado" : "Usuario Desactivado",
                    "'" + u.getUsername() + "' ahora está " + (nuevoStatus == 1 ? "ACTIVO." : "INACTIVO."));
            }
        } catch (Exception e) {
            addMsg(FacesMessage.SEVERITY_ERROR, "Error", "No se pudo cambiar el estatus: " + e.getMessage());
        }
    }

    public int getTotalUsuarios() {
        return usuarios != null ? usuarios.size() : 0;
    }

    public int getTotalActivos() {
        int c = 0;
        if (usuarios != null) {
            for (UsuarioAdminDto u : usuarios) {
                if (u.getStatus() == 1) c++;
            }
        }
        return c;
    }

    public int getTotalAdmins() {
        int c = 0;
        if (usuarios != null) {
            for (UsuarioAdminDto u : usuarios) {
                if (u.getIdRole() == 1) c++;
            }
        }
        return c;
    }

    private String extractErrorDetail(String body) {
        if (body == null || body.isEmpty()) return "Solicitud rechazada por el servidor.";
        try {
            JsonNode n = new ObjectMapper().readTree(body);
            if (n.has("detail")) return n.get("detail").asText();
        } catch (Exception ignored) {}
        return body;
    }

    private void addMsg(FacesMessage.Severity sev, String summary, String detail) {
        FacesContext.getCurrentInstance().addMessage(null, new FacesMessage(sev, summary, detail));
    }

    @Getter
    @Setter
    public static class UsuarioAdminDto implements Serializable {
        private static final long serialVersionUID = 1L;
        private Integer idUsuario;
        private String username;
        private String email;
        private String nombre;
        private String apellidoPaterno;
        private String apellidoMaterno;
        private String nombreCompleto;
        private Integer idRole;
        private String nameRole;
        private Integer status;
        private boolean mustChangePassword;
        private String createdAt;
        private Integer cuentasCount;

        public String getRoleBadgeStyle() {
            String base = "font-size: 0.78rem; font-weight: 800; padding: 2px 8px; border-radius: 999px; display: inline-block; ";
            if (idRole != null && idRole == 1) {
                return base + "background: rgba(124, 58, 237, 0.14); color: #6d28d9; border: 1px solid #a78bfa;";
            }
            if (idRole != null && idRole == 2) {
                return base + "background: rgba(2, 132, 199, 0.14); color: #0369a1; border: 1px solid #38bdf8;";
            }
            return base + "background: rgba(15, 118, 110, 0.14); color: #0f766e; border: 1px solid #5eead4;";
        }

        public String getStatusBadgeStyle() {
            String base = "font-size: 0.78rem; font-weight: 800; padding: 2px 8px; border-radius: 999px; display: inline-block; ";
            if (status != null && status == 1) {
                return base + "background: rgba(16, 185, 129, 0.15); color: #059669; border: 1px solid #10b981;";
            }
            return base + "background: rgba(239, 68, 68, 0.12); color: #dc2626; border: 1px solid #f87171;";
        }
    }
}
