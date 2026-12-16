package com.atalaia.correlation.beans;

import javax.annotation.PostConstruct;
import javax.faces.view.ViewScoped;
import javax.inject.Named;
import lombok.Getter;
import lombok.Setter;
import lombok.extern.slf4j.Slf4j;
import org.springframework.web.client.RestTemplate;
import org.springframework.beans.factory.annotation.Value;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.JsonNode;

import java.io.Serializable;
import java.util.List;
import java.util.Map;
import java.util.HashMap;
import java.util.ArrayList;
import org.primefaces.model.charts.ChartData;
import org.primefaces.model.charts.axes.cartesian.CartesianScales;
import org.primefaces.model.charts.axes.cartesian.linear.CartesianLinearAxes;
import org.primefaces.model.charts.bar.BarChartDataSet;
import org.primefaces.model.charts.bar.BarChartModel;
import org.primefaces.model.charts.bar.BarChartOptions;
import org.primefaces.model.charts.line.LineChartDataSet;
import org.primefaces.model.charts.line.LineChartModel;
import org.primefaces.model.charts.line.LineChartOptions;
import org.primefaces.model.charts.data.NumericPoint;
import org.primefaces.model.DualListModel;

@Named("dashboardBean")
@ViewScoped
@Getter
@Setter
@Slf4j
public class DashboardBean implements Serializable {

    private static final long serialVersionUID = 1L;

    // --- Singletons thread-safe para conexiones HTTP keep-alive, JSON y paralelización I/O ---
    private static final RestTemplate SHARED_REST_TEMPLATE = createSharedRestTemplate();
    private static final RestTemplate OPTIMIZER_REST_TEMPLATE = createOptimizerRestTemplate();
    private static final ObjectMapper SHARED_MAPPER = new ObjectMapper();
    private static final java.util.concurrent.ExecutorService UI_IO_EXECUTOR =
            java.util.concurrent.Executors.newFixedThreadPool(12, r -> {
                Thread t = new Thread(r, "AtalaiaUiHttpPool");
                t.setDaemon(true);
                return t;
            });

    private static RestTemplate createSharedRestTemplate() {
        org.springframework.http.client.SimpleClientHttpRequestFactory rf =
                new org.springframework.http.client.SimpleClientHttpRequestFactory();
        rf.setConnectTimeout(5000);
        rf.setReadTimeout(45000);
        return new RestTemplate(rf);
    }

    private static RestTemplate createOptimizerRestTemplate() {
        org.springframework.http.client.SimpleClientHttpRequestFactory rf =
                new org.springframework.http.client.SimpleClientHttpRequestFactory();
        rf.setConnectTimeout(5000);
        rf.setReadTimeout(240000);
        return new RestTemplate(rf);
    }

    @javax.inject.Inject
    private SecurityBean securityBean;

    // --- Catalogo de Simbolos desde BD ---
    private List<RatioSymbolDto> availablePairs = new ArrayList<>();

    // --- Caché estático institucional para acelerar navegación instantánea entre vistas ---
    private static volatile List<RatioSymbolDto> cachedCatalogo = null;
    private static volatile long cachedCatalogoTimestamp = 0;
    private static final long CATALOGO_TTL_MS = 600_000; // 10 minutos de caché
    private static final java.util.concurrent.ConcurrentHashMap<Integer, List<UserAccountDto>> cachedUserAccountsMap = new java.util.concurrent.ConcurrentHashMap<>();
    private static final java.util.concurrent.ConcurrentHashMap<Integer, Long> cachedUserAccountsTimestamp = new java.util.concurrent.ConcurrentHashMap<>();
    private static final long ACCOUNTS_TTL_MS = 120_000; // 2 minutos de caché

    public static void invalidateUserAccountsCache(Integer userId) {
        if (userId != null) {
            cachedUserAccountsMap.remove(userId);
            cachedUserAccountsTimestamp.remove(userId);
        } else {
            cachedUserAccountsMap.clear();
            cachedUserAccountsTimestamp.clear();
        }
    }
            // --- DTOs del Motor Cuantitativo (Pair Trading & Reversión a la Media) ---
        // --- DTOs para el Backtest de Señales Gráficas (Triángulos y Cuadros) ---
    // ==========================================
    // --- Balance General Global DTOs ---
    // ==========================================
    public static class GlobalBalanceSummaryDto implements java.io.Serializable {
        private Double disponible = 0.0;
        private Double balance = 0.0;
        private Double pnl = 0.0;
        private Double porcentajeMargen = 0.0;
        private Double margen = 0.0;

        public Double getDisponible() { return disponible; }
        public void setDisponible(Double disponible) { this.disponible = disponible; }
        public Double getBalance() { return balance; }
        public void setBalance(Double balance) { this.balance = balance; }
        public Double getPnl() { return pnl; }
        public void setPnl(Double pnl) { this.pnl = pnl; }
        public Double getPorcentajeMargen() { return porcentajeMargen; }
        public void setPorcentajeMargen(Double porcentajeMargen) { this.porcentajeMargen = porcentajeMargen; }
        public Double getMargen() { return margen; }
        public void setMargen(Double margen) { this.margen = margen; }

        public String getFormattedDisponible() {
            return String.format(java.util.Locale.US, "$%,.2f", disponible != null ? disponible : 0.0);
        }
        public String getFormattedBalance() {
            return String.format(java.util.Locale.US, "$%,.2f", balance != null ? balance : 0.0);
        }
        public String getFormattedPnl() {
            return String.format(java.util.Locale.US, "$%,.2f", pnl != null ? pnl : 0.0);
        }
        public String getPnlColor() {
            return (pnl != null && pnl >= 0.0) ? "#15803d" : "#dc2626";
        }
        public String getFormattedPorcentajeMargen() {
            return String.format(java.util.Locale.US, "%,.1f%%", porcentajeMargen != null ? porcentajeMargen : 0.0);
        }
        public String getFormattedMargen() {
            return String.format(java.util.Locale.US, "$%,.2f", margen != null ? margen : 0.0);
        }
    }

    public static class GlobalTicketDetailDto implements java.io.Serializable {
        private Integer idTrade;
        private String cuenta;
        private Integer idCuenta;
        private String estrategia = "—";
        private String setup = "—";
        private String ticketId;
        private String par;
        private String direccion;
        private Double cantidad = 0.0;
        private Double pnlNoRealizado = 0.0;
        private Double pxApertura = 0.0;
        private Double pxActual = 0.0;
        private Double margen = 0.0;

        public Integer getIdTrade() { return idTrade; }
        public void setIdTrade(Integer idTrade) { this.idTrade = idTrade; }
        public String getCuenta() { return cuenta; }
        public void setCuenta(String cuenta) { this.cuenta = cuenta; }
        public Integer getIdCuenta() { return idCuenta; }
        public void setIdCuenta(Integer idCuenta) { this.idCuenta = idCuenta; }
        public String getEstrategia() { return estrategia; }
        public void setEstrategia(String estrategia) { this.estrategia = estrategia; }
        public String getSetup() { return setup; }
        public void setSetup(String setup) { this.setup = setup; }
        public String getTicketId() { return ticketId; }
        public void setTicketId(String ticketId) { this.ticketId = ticketId; }
        public String getPar() { return par; }
        public void setPar(String par) { this.par = par; }
        public String getDireccion() { return direccion; }
        public void setDireccion(String direccion) { this.direccion = direccion; }
        public Double getCantidad() { return cantidad; }
        public void setCantidad(Double cantidad) { this.cantidad = cantidad; }
        public Double getPnlNoRealizado() { return pnlNoRealizado; }
        public void setPnlNoRealizado(Double pnlNoRealizado) { this.pnlNoRealizado = pnlNoRealizado; }
        public Double getPxApertura() { return pxApertura; }
        public void setPxApertura(Double pxApertura) { this.pxApertura = pxApertura; }
        public Double getPxActual() { return pxActual; }
        public void setPxActual(Double pxActual) { this.pxActual = pxActual; }
        public Double getMargen() { return margen; }
        public void setMargen(Double margen) { this.margen = margen; }

        public boolean isCompra() {
            return direccion != null && (direccion.toUpperCase().contains("COMP") || direccion.toUpperCase().contains("LARG") || direccion.toUpperCase().contains("BUY"));
        }
        public String getFormattedCantidad() {
            return String.format(java.util.Locale.US, "%,.0f", cantidad != null ? cantidad : 0.0);
        }
        public String getFormattedPnlNoRealizado() {
            if (pnlNoRealizado == null || Math.abs(pnlNoRealizado) < 0.001) return "$0.00";
            if (pnlNoRealizado > 0) {
                return String.format(java.util.Locale.US, "+$%,.2f", pnlNoRealizado);
            } else {
                return String.format(java.util.Locale.US, "-$%,.2f", Math.abs(pnlNoRealizado));
            }
        }
        public String getPnlColor() {
            if (pnlNoRealizado == null || Math.abs(pnlNoRealizado) < 0.001) return "#64748b";
            return (pnlNoRealizado > 0.0) ? "#16a34a" : "#dc2626";
        }
        public String getFormattedPxApertura() {
            if (pxApertura == null) return "0.00";
            return (pxApertura > 50.0) ? String.format(java.util.Locale.US, "%,.3f", pxApertura) : String.format(java.util.Locale.US, "%,.5f", pxApertura);
        }
        public String getFormattedPxActual() {
            if (pxActual == null) return "0.00";
            return (pxActual > 50.0) ? String.format(java.util.Locale.US, "%,.3f", pxActual) : String.format(java.util.Locale.US, "%,.5f", pxActual);
        }
        public String getFormattedMargen() {
            return String.format(java.util.Locale.US, "$%,.2f", margen != null ? margen : 0.0);
        }

        public String getEstrategiaColorBg() {
            if (estrategia == null) return "#f1f5f9";
            String s = estrategia.toUpperCase();
            if (s.contains("CART") || s.contains("RIDER")) return "#f3e8ff";
            if (s.contains("RATIO")) return "#e0f2fe";
            if (s.contains("COBERTURA")) return "#fef3c7";
            return "#f1f5f9";
        }

        public String getEstrategiaColorText() {
            if (estrategia == null) return "#475569";
            String s = estrategia.toUpperCase();
            if (s.contains("CART") || s.contains("RIDER")) return "#7e22ce";
            if (s.contains("RATIO")) return "#0369a1";
            if (s.contains("COBERTURA")) return "#b45309";
            return "#475569";
        }

        public String getEstrategiaColorBorder() {
            if (estrategia == null) return "#cbd5e1";
            String s = estrategia.toUpperCase();
            if (s.contains("CART") || s.contains("RIDER")) return "#d8b4fe";
            if (s.contains("RATIO")) return "#bae6fd";
            if (s.contains("COBERTURA")) return "#fde68a";
            return "#cbd5e1";
        }
    }

    public static class GlobalParGroupDto implements java.io.Serializable {
        private String id;
        private String par;
        private String estrategia = "—";
        private String direccion;
        private Double cantidad = 0.0;
        private Double pnlNoRealizado = 0.0;
        private Double pxApertura = 0.0;
        private Double pxActual = 0.0;
        private Double margen = 0.0;
        private List<GlobalTicketDetailDto> tickets = new ArrayList<>();

        public String getId() { return id; }
        public void setId(String id) { this.id = id; }
        public String getPar() { return par; }
        public void setPar(String par) { this.par = par; }
        public String getEstrategia() { return estrategia; }
        public void setEstrategia(String estrategia) { this.estrategia = estrategia; }
        public String getDireccion() { return direccion; }
        public void setDireccion(String direccion) { this.direccion = direccion; }
        public Double getCantidad() { return cantidad; }
        public void setCantidad(Double cantidad) { this.cantidad = cantidad; }
        public Double getPnlNoRealizado() { return pnlNoRealizado; }
        public void setPnlNoRealizado(Double pnlNoRealizado) { this.pnlNoRealizado = pnlNoRealizado; }
        public Double getPxApertura() { return pxApertura; }
        public void setPxApertura(Double pxApertura) { this.pxApertura = pxApertura; }
        public Double getPxActual() { return pxActual; }
        public void setPxActual(Double pxActual) { this.pxActual = pxActual; }
        public Double getMargen() { return margen; }
        public void setMargen(Double margen) { this.margen = margen; }
        public List<GlobalTicketDetailDto> getTickets() { return tickets; }
        public void setTickets(List<GlobalTicketDetailDto> tickets) { this.tickets = tickets; }

        public boolean isCompra() {
            return direccion != null && (direccion.toUpperCase().contains("COMP") || direccion.toUpperCase().contains("LARG") || direccion.toUpperCase().contains("BUY"));
        }
        public String getFormattedCantidad() {
            return String.format(java.util.Locale.US, "%,.0f", cantidad != null ? cantidad : 0.0);
        }
        public String getFormattedPnlNoRealizado() {
            if (pnlNoRealizado == null || Math.abs(pnlNoRealizado) < 0.001) return "$0.00";
            if (pnlNoRealizado > 0) {
                return String.format(java.util.Locale.US, "+$%,.2f", pnlNoRealizado);
            } else {
                return String.format(java.util.Locale.US, "-$%,.2f", Math.abs(pnlNoRealizado));
            }
        }
        public String getPnlColor() {
            if (pnlNoRealizado == null || Math.abs(pnlNoRealizado) < 0.001) return "#64748b";
            return (pnlNoRealizado > 0.0) ? "#16a34a" : "#dc2626";
        }
        public String getFormattedPxApertura() {
            if (pxApertura == null) return "0.00";
            return (pxApertura > 50.0) ? String.format(java.util.Locale.US, "%,.3f", pxApertura) : String.format(java.util.Locale.US, "%,.5f", pxApertura);
        }
        public String getFormattedPxActual() {
            if (pxActual == null) return "0.00";
            return (pxActual > 50.0) ? String.format(java.util.Locale.US, "%,.3f", pxActual) : String.format(java.util.Locale.US, "%,.5f", pxActual);
        }
        public String getFormattedMargen() {
            return String.format(java.util.Locale.US, "$%,.2f", margen != null ? margen : 0.0);
        }

        public String getEstrategiaColorBg() {
            if (estrategia == null) return "#f1f5f9";
            String s = estrategia.toUpperCase();
            if (s.contains("CART") || s.contains("RIDER")) return "#f3e8ff";
            if (s.contains("RATIO")) return "#e0f2fe";
            if (s.contains("COBERTURA")) return "#fef3c7";
            return "#f1f5f9";
        }

        public String getEstrategiaColorText() {
            if (estrategia == null) return "#475569";
            String s = estrategia.toUpperCase();
            if (s.contains("CART") || s.contains("RIDER")) return "#7e22ce";
            if (s.contains("RATIO")) return "#0369a1";
            if (s.contains("COBERTURA")) return "#b45309";
            return "#475569";
        }

        public String getEstrategiaColorBorder() {
            if (estrategia == null) return "#cbd5e1";
            String s = estrategia.toUpperCase();
            if (s.contains("CART") || s.contains("RIDER")) return "#d8b4fe";
            if (s.contains("RATIO")) return "#bae6fd";
            if (s.contains("COBERTURA")) return "#fde68a";
            return "#cbd5e1";
        }
    }

    public static class SignalBacktestMetricsDto implements java.io.Serializable {
        private String mode = "TRIANGLES_ONLY";
        private String modeLabel = "Solo Triángulos (Coincidentes)";
        private Integer totalTrades = 0;
        private Integer winningTrades = 0;
        private Integer losingTrades = 0;
        private Double winRate = 0.0;
        private Double profitFactor = 0.0;
        private Double sharpeRatio = 0.0;
        private Double maxDrawdown = 0.0;
        private Double totalReturnPct = 0.0;
        private Double netProfit = 0.0;
        private Double initialCapital = 10000.0;
        private Double finalCapital = 10000.0;
        private Double allocationPct = 3.0;
        private Double reqMarginPerMinLot = 20.0;
        private Double avgReturnPerCycle = 0.0;
        private Double avgPnlPerCycle = 0.0;
        private Double avgEntriesPerCycle = 0.0;
        private Integer totalCycles = 0;
        private Double avgCapitalRequiredPerCycle = 0.0;
        private Double avgPeakMarginPerCycle = 0.0;
        private Double avgAdverseFloatPerCycle = 0.0;
        private Integer marginCappedCycles = 0;
        private Integer totalStoppedEntries = 0;
        private Double totalCommission = 0.0;
        private Double capitalDisminuido = 0.0;
        private Double minCapital = 0.0;
        private Integer operatedDays = 0;

        public Double getCapitalDisminuido() { return capitalDisminuido != null ? capitalDisminuido : 0.0; }
        public void setCapitalDisminuido(Double capitalDisminuido) { this.capitalDisminuido = capitalDisminuido; }
        public Double getMinCapital() { return minCapital != null ? minCapital : 0.0; }
        public void setMinCapital(Double minCapital) { this.minCapital = minCapital; }
        public Integer getOperatedDays() { return operatedDays != null ? operatedDays : 0; }
        public void setOperatedDays(Integer operatedDays) { this.operatedDays = operatedDays; }
        public String getFormattedCapitalDisminuido() {
            return String.format(java.util.Locale.US, "%,.2f", capitalDisminuido != null ? capitalDisminuido : 0.0);
        }
        public String getFormattedMinCapital() {
            return String.format(java.util.Locale.US, "%,.2f", minCapital != null ? minCapital : 0.0);
        }
        public String getFormattedOperatedDays() {
            return String.format(java.util.Locale.US, "%,d", operatedDays != null ? operatedDays : 0);
        }

        public Double getAvgReturnPerCycle() { return avgReturnPerCycle != null ? avgReturnPerCycle : 0.0; }
        public void setAvgReturnPerCycle(Double avgReturnPerCycle) { this.avgReturnPerCycle = avgReturnPerCycle; }
        public Double getAvgPnlPerCycle() { return avgPnlPerCycle != null ? avgPnlPerCycle : 0.0; }
        public void setAvgPnlPerCycle(Double avgPnlPerCycle) { this.avgPnlPerCycle = avgPnlPerCycle; }
        public Double getAvgEntriesPerCycle() { return avgEntriesPerCycle != null ? avgEntriesPerCycle : 0.0; }
        public void setAvgEntriesPerCycle(Double avgEntriesPerCycle) { this.avgEntriesPerCycle = avgEntriesPerCycle; }
        public Integer getTotalCycles() { return totalCycles != null ? totalCycles : 0; }
        public void setTotalCycles(Integer totalCycles) { this.totalCycles = totalCycles; }

        public String getFormattedAvgReturnPerCycle() {
            if (avgReturnPerCycle == null) return "0.00%";
            return String.format(java.util.Locale.US, "%+.2f%%", avgReturnPerCycle);
        }

        public String getFormattedAvgPnlPerCycle() {
            if (avgPnlPerCycle == null) return "0.00";
            return String.format(java.util.Locale.US, "%+,.2f", avgPnlPerCycle);
        }

        public String getFormattedAvgEntriesPerCycle() {
            if (avgEntriesPerCycle == null) return "0.0";
            return String.format(java.util.Locale.US, "%.1f", avgEntriesPerCycle);
        }

        public Double getAvgCapitalRequiredPerCycle() { return avgCapitalRequiredPerCycle != null ? avgCapitalRequiredPerCycle : 0.0; }
        public void setAvgCapitalRequiredPerCycle(Double avgCapitalRequiredPerCycle) { this.avgCapitalRequiredPerCycle = avgCapitalRequiredPerCycle; }
        public Double getAvgPeakMarginPerCycle() { return avgPeakMarginPerCycle != null ? avgPeakMarginPerCycle : 0.0; }
        public void setAvgPeakMarginPerCycle(Double avgPeakMarginPerCycle) { this.avgPeakMarginPerCycle = avgPeakMarginPerCycle; }
        public Double getAvgAdverseFloatPerCycle() { return avgAdverseFloatPerCycle != null ? avgAdverseFloatPerCycle : 0.0; }
        public void setAvgAdverseFloatPerCycle(Double avgAdverseFloatPerCycle) { this.avgAdverseFloatPerCycle = avgAdverseFloatPerCycle; }
        public Integer getMarginCappedCycles() { return marginCappedCycles != null ? marginCappedCycles : 0; }
        public void setMarginCappedCycles(Integer marginCappedCycles) { this.marginCappedCycles = marginCappedCycles; }
        public Integer getTotalStoppedEntries() { return totalStoppedEntries != null ? totalStoppedEntries : 0; }
        public void setTotalStoppedEntries(Integer totalStoppedEntries) { this.totalStoppedEntries = totalStoppedEntries; }
        public Double getTotalCommission() { return totalCommission != null ? totalCommission : 0.0; }
        public void setTotalCommission(Double totalCommission) { this.totalCommission = totalCommission; }
        public String getFormattedTotalCommission() {
            return String.format(java.util.Locale.US, "%,.2f", totalCommission != null ? totalCommission : 0.0);
        }

        public String getFormattedAvgCapitalRequiredPerCycle() {
            if (avgCapitalRequiredPerCycle == null) return "0.00";
            return String.format(java.util.Locale.US, "%,.2f", avgCapitalRequiredPerCycle);
        }

        public String getFormattedAvgPeakMarginPerCycle() {
            if (avgPeakMarginPerCycle == null) return "0.00";
            return String.format(java.util.Locale.US, "%,.2f", avgPeakMarginPerCycle);
        }

        public String getFormattedAvgAdverseFloatPerCycle() {
            if (avgAdverseFloatPerCycle == null) return "0.00";
            return String.format(java.util.Locale.US, "%,.2f", avgAdverseFloatPerCycle);
        }
        public String getFormattedTotalTrades() {
            return String.format(java.util.Locale.US, "%,d", totalTrades != null ? totalTrades : 0);
        }
        public String getFormattedWinningTrades() {
            return String.format(java.util.Locale.US, "%,d", winningTrades != null ? winningTrades : 0);
        }
        public String getFormattedLosingTrades() {
            return String.format(java.util.Locale.US, "%,d", losingTrades != null ? losingTrades : 0);
        }
        public String getFormattedProfitFactor() {
            return String.format(java.util.Locale.US, "%,.2f", profitFactor != null ? profitFactor : 0.0);
        }
        public String getFormattedSharpeRatio() {
            return String.format(java.util.Locale.US, "%,.2f", sharpeRatio != null ? sharpeRatio : 0.0);
        }
        public String getFormattedMaxDrawdown() {
            return String.format(java.util.Locale.US, "%,.2f", maxDrawdown != null ? maxDrawdown : 0.0);
        }
        public String getFormattedTotalReturnPct() {
            return String.format(java.util.Locale.US, "%,.2f", totalReturnPct != null ? totalReturnPct : 0.0);
        }
        public String getFormattedTotalCycles() {
            return String.format(java.util.Locale.US, "%,d", totalCycles != null ? totalCycles : 0);
        }

        public String getMode() { return mode; }
        public void setMode(String mode) { this.mode = mode; }
        public String getModeLabel() { return modeLabel; }
        public void setModeLabel(String modeLabel) { this.modeLabel = modeLabel; }
        public Integer getTotalTrades() { return totalTrades; }
        public void setTotalTrades(Integer totalTrades) { this.totalTrades = totalTrades; }
        public Integer getWinningTrades() { return winningTrades; }
        public void setWinningTrades(Integer winningTrades) { this.winningTrades = winningTrades; }
        public Integer getLosingTrades() { return losingTrades; }
        public void setLosingTrades(Integer losingTrades) { this.losingTrades = losingTrades; }
        public Double getWinRate() { return winRate; }
        public void setWinRate(Double winRate) { this.winRate = winRate; }
        public Double getProfitFactor() { return profitFactor; }
        public void setProfitFactor(Double profitFactor) { this.profitFactor = profitFactor; }
        public Double getSharpeRatio() { return sharpeRatio; }
        public void setSharpeRatio(Double sharpeRatio) { this.sharpeRatio = sharpeRatio; }
        public Double getMaxDrawdown() { return maxDrawdown; }
        public void setMaxDrawdown(Double maxDrawdown) { this.maxDrawdown = maxDrawdown; }
        public Double getTotalReturnPct() { return totalReturnPct; }
        public void setTotalReturnPct(Double totalReturnPct) { this.totalReturnPct = totalReturnPct; }
        public Double getNetProfit() { return netProfit; }
        public void setNetProfit(Double netProfit) { this.netProfit = netProfit; }
        public Double getNetPnl() { return getNetProfit(); }
        public String getFormattedWinRate() {
            return String.format(java.util.Locale.US, "%.1f", winRate != null ? winRate : 0.0);
        }
        public Double getMaxDrawdownPct() { return maxDrawdown != null ? maxDrawdown : 0.0; }
        public Double getInitialCapital() { return initialCapital; }
        public void setInitialCapital(Double initialCapital) { this.initialCapital = initialCapital; }
        public Double getFinalCapital() { return finalCapital; }
        public void setFinalCapital(Double finalCapital) { this.finalCapital = finalCapital; }
        public Double getAllocationPct() { return allocationPct; }
        public void setAllocationPct(Double allocationPct) { this.allocationPct = allocationPct; }
        public Double getReqMarginPerMinLot() { return reqMarginPerMinLot; }
        public void setReqMarginPerMinLot(Double reqMarginPerMinLot) { this.reqMarginPerMinLot = reqMarginPerMinLot; }
        public String getFormattedInitialCapital() {
            return initialCapital != null ? String.format(java.util.Locale.US, "%,.2f", initialCapital) : "0.00";
        }
        public String getFormattedFinalCapital() {
            return finalCapital != null ? String.format(java.util.Locale.US, "%,.2f", finalCapital) : "0.00";
        }
        public String getFormattedNetProfit() {
            return netProfit != null ? String.format(java.util.Locale.US, "%,.2f", netProfit) : "0.00";
        }
        public String getFormattedReqMarginPerMinLot() {
            return reqMarginPerMinLot != null ? String.format(java.util.Locale.US, "%,.2f", reqMarginPerMinLot) : "0.00";
        }
        public String getFormattedAllocationPct() {
            if (allocationPct == null) return "3";
            if (allocationPct == Math.floor(allocationPct)) {
                return String.format(java.util.Locale.US, "%.0f", allocationPct);
            }
            return String.format(java.util.Locale.US, "%.1f", allocationPct);
        }
    }

    public static class ActiveTradeItemDto implements java.io.Serializable {
        private int idTrade;
        private String symbol;
        private String direction;
        private double size;
        private double entryPrice;
        private double currentPrice;
        private double margin;
        private double pnl;
        private String openTime;
        private String status = "OPEN";
        private Double takeProfit;
        private Double stopLoss;
        private boolean breakEven;
        private boolean hasBe;
        private Double bePrice;
        private boolean hasTsl;
        private Double tslPrice;

        public int getIdTrade() { return idTrade; }
        public void setIdTrade(int idTrade) { this.idTrade = idTrade; }
        public String getSymbol() { return symbol; }
        public void setSymbol(String symbol) { this.symbol = symbol; }
        public String getDirection() { return direction; }
        public void setDirection(String direction) { this.direction = direction; }
        public double getSize() { return size; }
        public void setSize(double size) { this.size = size; }
        public double getEntryPrice() { return entryPrice; }
        public void setEntryPrice(double entryPrice) { this.entryPrice = entryPrice; }
        public double getCurrentPrice() { return currentPrice; }
        public void setCurrentPrice(double currentPrice) { this.currentPrice = currentPrice; }
        public double getMargin() { return margin; }
        public void setMargin(double margin) { this.margin = margin; }
        public double getPnl() { return pnl; }
        public void setPnl(double pnl) { this.pnl = pnl; }
        public String getOpenTime() { return openTime; }
        public void setOpenTime(String openTime) { this.openTime = openTime; }
        public String getStatus() { return status; }
        public void setStatus(String status) { this.status = status; }
        public Double getTakeProfit() { return takeProfit; }
        public void setTakeProfit(Double takeProfit) { this.takeProfit = takeProfit; }
        public Double getStopLoss() { return stopLoss; }
        public void setStopLoss(Double stopLoss) { this.stopLoss = stopLoss; }
        public boolean isBreakEven() { return breakEven; }
        public void setBreakEven(boolean breakEven) { this.breakEven = breakEven; }
        public boolean isHasBe() { return hasBe; }
        public void setHasBe(boolean hasBe) { this.hasBe = hasBe; }
        public Double getBePrice() { return bePrice; }
        public void setBePrice(Double bePrice) { this.bePrice = bePrice; }
        public boolean isHasTsl() { return hasTsl; }
        public void setHasTsl(boolean hasTsl) { this.hasTsl = hasTsl; }
        public Double getTslPrice() { return tslPrice; }
        public void setTslPrice(Double tslPrice) { this.tslPrice = tslPrice; }
        private String strategy = "RATIO";
        public String getStrategy() { return strategy; }
        public void setStrategy(String strategy) { this.strategy = strategy; }
        public boolean isCoverage() { return "COBERTURA".equalsIgnoreCase(strategy); }

        public String getFormattedEntryPrice() { return String.format(java.util.Locale.US, "%,.6f", entryPrice); }
        public String getFormattedCurrentPrice() { return String.format(java.util.Locale.US, "%,.6f", currentPrice); }
        public String getFormattedMargin() { return String.format(java.util.Locale.US, "%,.2f", margin); }
        public String getFormattedPnl() { return String.format(java.util.Locale.US, "%,.2f", pnl); }
        public String getFormattedUnits() { return ActiveCycleSummaryDto.formatSizeDisplay(size); }
        public String getFormattedSize() { return ActiveCycleSummaryDto.formatSizeDisplay(size); }
    }

    public static class ActiveEntryGroupDto implements java.io.Serializable {
        private String date = "";
        private String openTime = "";
        private String candleTime = "";
        private String badgeLabel = "";
        private String fullLabel = "";
        private double sizeA = 0.0;
        private double sizeB = 0.0;
        private double weightedPriceA = 0.0;
        private double weightedPriceB = 0.0;
        private String dirA = "BUY";
        private String dirB = "SELL";
        private int tradeCount = 0;

        public String getDate() { return date; }
        public void setDate(String date) { this.date = date; }
        public String getOpenTime() { return openTime; }
        public void setOpenTime(String openTime) { this.openTime = openTime; }
        public String getCandleTime() { return candleTime; }
        public void setCandleTime(String candleTime) { this.candleTime = candleTime; }
        public String getBadgeLabel() { return badgeLabel; }
        public void setBadgeLabel(String badgeLabel) { this.badgeLabel = badgeLabel; }
        public String getFullLabel() { return fullLabel; }
        public void setFullLabel(String fullLabel) { this.fullLabel = fullLabel; }
        public double getSizeA() { return sizeA; }
        public void setSizeA(double sizeA) { this.sizeA = sizeA; }
        public double getSizeB() { return sizeB; }
        public void setSizeB(double sizeB) { this.sizeB = sizeB; }
        public double getWeightedPriceA() { return weightedPriceA; }
        public void setWeightedPriceA(double weightedPriceA) { this.weightedPriceA = weightedPriceA; }
        public double getWeightedPriceB() { return weightedPriceB; }
        public void setWeightedPriceB(double weightedPriceB) { this.weightedPriceB = weightedPriceB; }
        public String getDirA() { return dirA; }
        public void setDirA(String dirA) { this.dirA = dirA; }
        public String getDirB() { return dirB; }
        public void setDirB(String dirB) { this.dirB = dirB; }
        public int getTradeCount() { return tradeCount; }
        public void setTradeCount(int tradeCount) { this.tradeCount = tradeCount; }
    }

    public static class ActiveCycleSummaryDto implements java.io.Serializable {
        private String setup = "";
        private String pairA = "";
        private String pairB = "";
        private boolean hasActiveCycle = false;
        private int totalOpenTrades = 0;
        private double totalMargin = 0.0;
        private double marginA = 0.0;
        private double marginB = 0.0;
        private double totalPnl = 0.0;
        private double returnPct = 0.0;
        private double pnlA = 0.0;
        private double pnlB = 0.0;
        private String direction = "";
        private String firstEntryDate = "";
        private String lastEntryDate = "";
        private String timeframe = "1d";
        private String lastSignalType = "";
        private double availableCapital = 0.0;
        private double accumCapital = 0.0;
        private boolean isWin = true;
        private int cycleNum = 1;

        public int getCycleNum() { return cycleNum; }
        public void setCycleNum(int cycleNum) { this.cycleNum = cycleNum; }
        private double sizeA = 0.0;
        private double sizeB = 0.0;
        private double avgEntryPriceA = 0.0;
        private double avgEntryPriceB = 0.0;
        private double currentPriceA = 0.0;
        private double currentPriceB = 0.0;
        private String dirA = "BUY";
        private String dirB = "SELL";
        private List<ActiveTradeItemDto> trades = new ArrayList<>();

        public String getSetup() { return setup; }
        public void setSetup(String setup) { this.setup = setup; }
        public String getPairA() { return pairA; }
        public void setPairA(String pairA) { this.pairA = pairA; }
        public String getPairB() { return pairB; }
        public void setPairB(String pairB) { this.pairB = pairB; }
        public boolean isHasActiveCycle() { return hasActiveCycle; }
        public void setHasActiveCycle(boolean hasActiveCycle) { this.hasActiveCycle = hasActiveCycle; }
        public int getTotalOpenTrades() { return totalOpenTrades; }
        public void setTotalOpenTrades(int totalOpenTrades) { this.totalOpenTrades = totalOpenTrades; }
        public double getTotalMargin() { return totalMargin; }
        public void setTotalMargin(double totalMargin) { this.totalMargin = totalMargin; }
        public double getMarginA() { return marginA; }
        public void setMarginA(double marginA) { this.marginA = marginA; }
        public double getMarginB() { return marginB; }
        public void setMarginB(double marginB) { this.marginB = marginB; }
        public double getTotalPnl() { return totalPnl; }
        public void setTotalPnl(double totalPnl) { this.totalPnl = totalPnl; }
        public double getReturnPct() { return returnPct; }
        public void setReturnPct(double returnPct) { this.returnPct = returnPct; }
        public double getPnlA() { return pnlA; }
        public void setPnlA(double pnlA) { this.pnlA = pnlA; }
        public double getPnlB() { return pnlB; }
        public void setPnlB(double pnlB) { this.pnlB = pnlB; }
        public String getDirection() { return direction; }
        public void setDirection(String direction) { this.direction = direction; }
        public String getFirstEntryDate() { return firstEntryDate; }
        public void setFirstEntryDate(String firstEntryDate) { this.firstEntryDate = firstEntryDate; }
        public String getLastEntryDate() { return lastEntryDate; }
        public void setLastEntryDate(String lastEntryDate) { this.lastEntryDate = lastEntryDate; }
        public String getTimeframe() { return timeframe; }
        public void setTimeframe(String timeframe) { this.timeframe = timeframe; }
        public String getLastSignalType() { return lastSignalType; }
        public void setLastSignalType(String lastSignalType) { this.lastSignalType = lastSignalType; }
        public double getAvailableCapital() { return availableCapital; }
        public void setAvailableCapital(double availableCapital) { this.availableCapital = availableCapital; }
        public double getAccumCapital() { return accumCapital; }
        public void setAccumCapital(double accumCapital) { this.accumCapital = accumCapital; }
        public boolean isIsWin() { return isWin; }
        public void setIsWin(boolean isWin) { this.isWin = isWin; }
        public double getSizeA() { return sizeA; }
        public void setSizeA(double sizeA) { this.sizeA = sizeA; }
        public double getSizeB() { return sizeB; }
        public void setSizeB(double sizeB) { this.sizeB = sizeB; }
        public double getAvgEntryPriceA() { return avgEntryPriceA; }
        public void setAvgEntryPriceA(double avgEntryPriceA) { this.avgEntryPriceA = avgEntryPriceA; }
        public double getAvgEntryPriceB() { return avgEntryPriceB; }
        public void setAvgEntryPriceB(double avgEntryPriceB) { this.avgEntryPriceB = avgEntryPriceB; }
        public double getCurrentPriceA() { return currentPriceA; }
        public void setCurrentPriceA(double currentPriceA) { this.currentPriceA = currentPriceA; }
        public double getCurrentPriceB() { return currentPriceB; }
        public void setCurrentPriceB(double currentPriceB) { this.currentPriceB = currentPriceB; }

        public static String formatSizeDisplay(double val) {
            if (val == 0.0) return "0";
            if (Math.abs(val - Math.round(val)) > 1e-5) {
                if (Math.abs(val * 100.0 - Math.round(val * 100.0)) > 1e-4) {
                    return String.format(java.util.Locale.US, "%,.4f", val);
                }
                return String.format(java.util.Locale.US, "%,.2f", val);
            }
            if (val > 0.0 && val < 10.0) {
                return String.format(java.util.Locale.US, "%,.2f", val);
            }
            return String.format(java.util.Locale.US, "%,.0f", val);
        }

        public String getFormattedSizeA() { return formatSizeDisplay(sizeA); }
        public String getFormattedSizeB() { return formatSizeDisplay(sizeB); }
        public String getFormattedAvgEntryPriceA() {
            if (pairA != null && pairA.contains("JPY")) {
                return String.format(java.util.Locale.US, "%,.3f", avgEntryPriceA);
            }
            return String.format(java.util.Locale.US, "%,.5f", avgEntryPriceA);
        }
        public String getFormattedAvgEntryPriceB() {
            if (pairB != null && pairB.contains("JPY")) {
                return String.format(java.util.Locale.US, "%,.3f", avgEntryPriceB);
            }
            return String.format(java.util.Locale.US, "%,.5f", avgEntryPriceB);
        }

        public double getRatioEntryPrice() {
            if (avgEntryPriceB > 0) {
                return avgEntryPriceA / avgEntryPriceB;
            }
            return 0.0;
        }

        public String getFormattedRatioEntryPrice() {
            double r = getRatioEntryPrice();
            if (r > 0) {
                if ((pairA != null && pairA.contains("JPY")) || (pairB != null && pairB.contains("JPY"))) {
                    return String.format(java.util.Locale.US, "%,.3f", r);
                }
                return String.format(java.util.Locale.US, "%,.5f", r);
            }
            return "-";
        }

        public double getRatioCurrentPrice() {
            if (currentPriceB > 0) {
                return currentPriceA / currentPriceB;
            }
            return 0.0;
        }

        public String getFormattedRatioCurrentPrice() {
            double r = getRatioCurrentPrice();
            if (r > 0) {
                if ((pairA != null && pairA.contains("JPY")) || (pairB != null && pairB.contains("JPY"))) {
                    return String.format(java.util.Locale.US, "%,.3f", r);
                }
                return String.format(java.util.Locale.US, "%,.5f", r);
            }
            return "-";
        }
        public String getFormattedCurrentPriceA() {
            if (pairA != null && pairA.contains("JPY")) {
                return String.format(java.util.Locale.US, "%,.3f", currentPriceA);
            }
            return String.format(java.util.Locale.US, "%,.5f", currentPriceA);
        }
        public String getFormattedCurrentPriceB() {
            if (pairB != null && pairB.contains("JPY")) {
                return String.format(java.util.Locale.US, "%,.3f", currentPriceB);
            }
            return String.format(java.util.Locale.US, "%,.5f", currentPriceB);
        }
        public String getDirA() { return dirA; }
        public void setDirA(String dirA) { this.dirA = dirA; }
        public String getDirB() { return dirB; }
        public void setDirB(String dirB) { this.dirB = dirB; }
        public boolean isBuyA() { return dirA != null && (dirA.equalsIgnoreCase("BUY") || dirA.toUpperCase().contains("LARG")); }
        public boolean isBuyB() { return dirB != null && (dirB.equalsIgnoreCase("BUY") || dirB.toUpperCase().contains("LARG")); }
        public boolean isWinA() { return pnlA >= 0; }
        public boolean isWinB() { return pnlB >= 0; }
        public String getColorA() { return isBuyA() ? "#15803d" : "#b91c1c"; }
        public String getColorB() { return isBuyB() ? "#15803d" : "#b91c1c"; }
        public String getPnlColorA() { return pnlA >= 0 ? "#15803d" : "#b91c1c"; }
        public String getPnlColorB() { return pnlB >= 0 ? "#15803d" : "#b91c1c"; }
        public String getPnlColor() { return totalPnl >= 0 ? "#15803d" : "#b91c1c"; }
        public String getBgColor() { return totalPnl >= 0 ? "#f0fdf4" : "#fef2f2"; }
        public String getBorderColor() { return totalPnl >= 0 ? "#bbf7d0" : "#fecaca"; }
        public String getPnlSignA() { return pnlA >= 0 ? "+" : ""; }
        public String getPnlSignB() { return pnlB >= 0 ? "+" : ""; }

        public List<ActiveTradeItemDto> getTrades() { return trades; }
        public void setTrades(List<ActiveTradeItemDto> trades) { this.trades = trades; }

        private List<ActiveEntryGroupDto> entryGroups = new ArrayList<>();
        public List<ActiveEntryGroupDto> getEntryGroups() { return entryGroups; }
        public void setEntryGroups(List<ActiveEntryGroupDto> entryGroups) { this.entryGroups = entryGroups; }

        public String getEntryGroupsJson() {
            try {
                if (entryGroups == null || entryGroups.isEmpty()) return "[]";
                com.fasterxml.jackson.databind.ObjectMapper mapper = new com.fasterxml.jackson.databind.ObjectMapper();
                return mapper.writeValueAsString(entryGroups);
            } catch (Exception e) {
                return "[]";
            }
        }
        public void setEntryGroupsJson(String entryGroupsJson) {
            // Setter no-op para evitar javax.el.PropertyNotWritableException en fases JSF
        }

        public String getTradesJson() {
            try {
                if (trades == null || trades.isEmpty()) return "[]";
                com.fasterxml.jackson.databind.ObjectMapper mapper = new com.fasterxml.jackson.databind.ObjectMapper();
                return mapper.writeValueAsString(trades);
            } catch (Exception e) {
                return "[]";
            }
        }
        public void setTradesJson(String tradesJson) {
            // Setter no-op para evitar javax.el.PropertyNotWritableException en fases JSF
        }

        public String getPnlSign() { return totalPnl >= 0 ? "+" : ""; }
        public String getRetSign() { return returnPct >= 0 ? "+" : ""; }
        public String getFormattedTotalPnl() { return String.format(java.util.Locale.US, "%,.2f", totalPnl); }
        public String getFormattedReturnPct() { return String.format(java.util.Locale.US, "%,.1f", returnPct); }
        public double getReturnPctA() { return marginA > 0 ? (pnlA / marginA) * 100.0 : 0.0; }
        public double getReturnPctB() { return marginB > 0 ? (pnlB / marginB) * 100.0 : 0.0; }
        public String getRetSignA() { return getReturnPctA() >= 0 ? "+" : ""; }
        public String getRetSignB() { return getReturnPctB() >= 0 ? "+" : ""; }
        public String getFormattedReturnPctA() { return String.format(java.util.Locale.US, "%,.1f", getReturnPctA()); }
        public String getFormattedReturnPctB() { return String.format(java.util.Locale.US, "%,.1f", getReturnPctB()); }
        public String getFormattedTotalMargin() { return String.format(java.util.Locale.US, "%,.2f", totalMargin); }
        public String getFormattedMarginA() { return String.format(java.util.Locale.US, "%,.2f", marginA); }
        public String getFormattedMarginB() { return String.format(java.util.Locale.US, "%,.2f", marginB); }
        public String getFormattedPnlA() { return String.format(java.util.Locale.US, "%,.2f", pnlA); }
        public String getFormattedPnlB() { return String.format(java.util.Locale.US, "%,.2f", pnlB); }

        private boolean hasCoverageA = false;
        private boolean hasCoverageB = false;
        private double coverageSizeA = 0.0;
        private double coverageSizeB = 0.0;
        private double coverageMarginA = 0.0;
        private double coverageMarginB = 0.0;
        private double coveragePnlA = 0.0;
        private double coveragePnlB = 0.0;
        private double coverageReturnPctA = 0.0;
        private double coverageReturnPctB = 0.0;
        private String coverageDirA = "";
        private String coverageDirB = "";
        private String coverageTypeA = "";
        private String coverageTypeB = "";

        public String getCoverageTypeA() { return coverageTypeA; }
        public void setCoverageTypeA(String coverageTypeA) { this.coverageTypeA = coverageTypeA; }
        public String getCoverageTypeB() { return coverageTypeB; }
        public void setCoverageTypeB(String coverageTypeB) { this.coverageTypeB = coverageTypeB; }
        public boolean isCoverageInicialA() { return "INICIAL".equalsIgnoreCase(coverageTypeA); }
        public boolean isCoverageInicialB() { return "INICIAL".equalsIgnoreCase(coverageTypeB); }
        public String getCoverageIconA() { return isCoverageInicialA() ? "pi pi-send" : "pi pi-shield"; }
        public String getCoverageIconB() { return isCoverageInicialB() ? "pi pi-send" : "pi pi-shield"; }
        public String getCoverageLabelA() { return isCoverageInicialA() ? "COB. INICIAL" : "COBERTURA"; }
        public String getCoverageLabelB() { return isCoverageInicialB() ? "COB. INICIAL" : "COBERTURA"; }
        private double minus10PriceA = 0.0;
        private double minus10PriceB = 0.0;

        public double getMinus10PriceA() { return minus10PriceA; }
        public void setMinus10PriceA(double minus10PriceA) { this.minus10PriceA = minus10PriceA; }
        public double getMinus10PriceB() { return minus10PriceB; }
        public void setMinus10PriceB(double minus10PriceB) { this.minus10PriceB = minus10PriceB; }

        public boolean isHasCoverageA() { return hasCoverageA; }
        public void setHasCoverageA(boolean hasCoverageA) { this.hasCoverageA = hasCoverageA; }
        public boolean isHasCoverageB() { return hasCoverageB; }
        public void setHasCoverageB(boolean hasCoverageB) { this.hasCoverageB = hasCoverageB; }
        public double getCoverageSizeA() { return coverageSizeA; }
        public void setCoverageSizeA(double coverageSizeA) { this.coverageSizeA = coverageSizeA; }
        public double getCoverageSizeB() { return coverageSizeB; }
        public void setCoverageSizeB(double coverageSizeB) { this.coverageSizeB = coverageSizeB; }
        public double getCoverageMarginA() { return coverageMarginA; }
        public void setCoverageMarginA(double coverageMarginA) { this.coverageMarginA = coverageMarginA; }
        public double getCoverageMarginB() { return coverageMarginB; }
        public void setCoverageMarginB(double coverageMarginB) { this.coverageMarginB = coverageMarginB; }
        public String getFormattedCoverageMarginA() { return String.format(java.util.Locale.US, "$%,.2f", coverageMarginA); }
        public String getFormattedCoverageMarginB() { return String.format(java.util.Locale.US, "$%,.2f", coverageMarginB); }
        public double getCoveragePnlA() { return coveragePnlA; }
        public void setCoveragePnlA(double coveragePnlA) { this.coveragePnlA = coveragePnlA; }
        public double getCoveragePnlB() { return coveragePnlB; }
        public void setCoveragePnlB(double coveragePnlB) { this.coveragePnlB = coveragePnlB; }
        public double getCoverageReturnPctA() { return coverageReturnPctA; }
        public void setCoverageReturnPctA(double coverageReturnPctA) { this.coverageReturnPctA = coverageReturnPctA; }
        public double getCoverageReturnPctB() { return coverageReturnPctB; }
        public void setCoverageReturnPctB(double coverageReturnPctB) { this.coverageReturnPctB = coverageReturnPctB; }
        public String getCoverageDirA() { return coverageDirA; }
        public void setCoverageDirA(String coverageDirA) { this.coverageDirA = coverageDirA; }
        public String getCoverageDirB() { return coverageDirB; }
        public void setCoverageDirB(String coverageDirB) { this.coverageDirB = coverageDirB; }

        public String getFormattedCoverageSizeA() { return String.format(java.util.Locale.US, "%,.0f", coverageSizeA); }
        public String getFormattedCoverageSizeB() { return String.format(java.util.Locale.US, "%,.0f", coverageSizeB); }
        public String getFormattedCoveragePnlA() {
            return String.format(java.util.Locale.US, "%s$%,.2f", coveragePnlA >= 0 ? "+" : "-", Math.abs(coveragePnlA));
        }
        public String getFormattedCoveragePnlB() {
            return String.format(java.util.Locale.US, "%s$%,.2f", coveragePnlB >= 0 ? "+" : "-", Math.abs(coveragePnlB));
        }
        public String getCoveragePnlColorA() { return coveragePnlA >= 0 ? "#15803d" : "#b91c1c"; }
        public String getCoveragePnlColorB() { return coveragePnlB >= 0 ? "#15803d" : "#b91c1c"; }
        public String getCoverageBgColorA() { return coveragePnlA >= 0 ? "#ecfdf5" : "#fef2f2"; }
        public String getCoverageBgColorB() { return coveragePnlB >= 0 ? "#ecfdf5" : "#fef2f2"; }
        public String getCoverageBorderColorA() { return coveragePnlA >= 0 ? "#a7f3d0" : "#fecaca"; }
        public String getCoverageBorderColorB() { return coveragePnlB >= 0 ? "#a7f3d0" : "#fecaca"; }
        public String getFormattedCoverageReturnPctA() {
            return String.format(java.util.Locale.US, "%s%.1f%%", coverageReturnPctA >= 0 ? "+" : "-", Math.abs(coverageReturnPctA));
        }
        public String getFormattedCoverageReturnPctB() {
            return String.format(java.util.Locale.US, "%s%.1f%%", coverageReturnPctB >= 0 ? "+" : "-", Math.abs(coverageReturnPctB));
        }
        public String getShortDirection() {
            if (direction == null || direction.isEmpty()) return "N/A";
            return direction.replace("LONG ", "L:").replace("SHORT ", "S:").replace(" / ", " | ");
        }
    }

    public static class SignalTradeDto implements java.io.Serializable {
        private Integer tradeNum;
        private String signalType;
        private Boolean isSubtotal = false;
        private Integer cycleNum = 1;
        private Integer cycleTotalTrades = 1;
        private Double cycleTotalInvested = 2000.0;
        private Double cycleTotalPnl = 0.0;
        private Double cycleAvgReturnPct = 0.0;
        private String direction;
        private Double allocatedCapital = 2000.0;
        private String entryDate;
        private String exitDate;
        private Double entryPriceA;
        private Double exitPriceA;
        private Double entryPriceB;
        private Double exitPriceB;
        private Integer durationBars;
        private Double returnPct;
        private Double pnl;
        private String exitReason;
        private Boolean isWin;
        private Integer multA;
        private Integer multB;
        private Integer unitsA;
        private Integer unitsB;
        private Double pipsA;
        private Double pipsB;
        private Double pnlA;
        private Double pnlB;
        private Double marginA;
        private Double marginB;
        private Double availableCapital;
        private Double accumCapital;
        private Boolean isOpen = false;
        private Boolean isMarginCapped = false;
        private Integer stoppedEntriesCount = 0;
        private Double peakCapitalRequired = 0.0;
        private Double peakMargin = 0.0;
        private Double maxAdverseFloat = 0.0;
        private Double marginAccountPct = 0.0;
        private Double marginIndicator = 0.0;
        private Boolean isSkipped = false;
        private Double commission;

        public Integer getTradeNum() { return tradeNum; }
        public void setTradeNum(Integer tradeNum) { this.tradeNum = tradeNum; }
        public String getSignalType() { return signalType; }
        public void setSignalType(String signalType) { this.signalType = signalType; }
        public Integer getCycleNum() { return cycleNum; }
        public void setCycleNum(Integer cycleNum) { this.cycleNum = cycleNum; }
        public Integer getCycleTotalTrades() { return cycleTotalTrades; }
        public void setCycleTotalTrades(Integer cycleTotalTrades) { this.cycleTotalTrades = cycleTotalTrades; }
        public Double getCycleTotalInvested() { return cycleTotalInvested; }
        public void setCycleTotalInvested(Double cycleTotalInvested) { this.cycleTotalInvested = cycleTotalInvested; }
        public Double getCycleTotalPnl() { return cycleTotalPnl; }
        public void setCycleTotalPnl(Double cycleTotalPnl) { this.cycleTotalPnl = cycleTotalPnl; }
        public Double getCycleAvgReturnPct() { return cycleAvgReturnPct; }
        public void setCycleAvgReturnPct(Double cycleAvgReturnPct) { this.cycleAvgReturnPct = cycleAvgReturnPct; }
        public String getDirection() { return direction; }
        public void setDirection(String direction) { this.direction = direction; }
        public Double getAllocatedCapital() { return allocatedCapital; }
        public void setAllocatedCapital(Double allocatedCapital) { this.allocatedCapital = allocatedCapital; }
        public String getEntryDate() { return entryDate; }
        public void setEntryDate(String entryDate) { this.entryDate = entryDate; }
        public String getExitDate() { return exitDate; }
        public void setExitDate(String exitDate) { this.exitDate = exitDate; }
        public Double getEntryPriceA() { return entryPriceA; }
        public void setEntryPriceA(Double entryPriceA) { this.entryPriceA = entryPriceA; }
        public Double getExitPriceA() { return exitPriceA; }
        public void setExitPriceA(Double exitPriceA) { this.exitPriceA = exitPriceA; }
        public Double getEntryPriceB() { return entryPriceB; }
        public void setEntryPriceB(Double entryPriceB) { this.entryPriceB = entryPriceB; }
        public Double getExitPriceB() { return exitPriceB; }
        public void setExitPriceB(Double exitPriceB) { this.exitPriceB = exitPriceB; }
        public Integer getDurationBars() { return durationBars; }
        public void setDurationBars(Integer durationBars) { this.durationBars = durationBars; }
        public Double getReturnPct() { return returnPct; }
        public void setReturnPct(Double returnPct) { this.returnPct = returnPct; }
        public Double getPnl() { return pnl; }
        public void setPnl(Double pnl) { this.pnl = pnl; }
        public String getExitReason() { return exitReason; }
        public void setExitReason(String exitReason) { this.exitReason = exitReason; }
        public Boolean getIsWin() { return isWin; }
        public void setIsWin(Boolean isWin) { this.isWin = isWin; }
        public Boolean getIsSubtotal() { return isSubtotal != null && isSubtotal; }
        public void setIsSubtotal(Boolean isSubtotal) { this.isSubtotal = isSubtotal; }
        public Integer getMultA() { return multA; }
        public void setMultA(Integer multA) { this.multA = multA; }
        public Integer getMultB() { return multB; }
        public void setMultB(Integer multB) { this.multB = multB; }
        public Integer getUnitsA() { return unitsA; }
        public void setUnitsA(Integer unitsA) { this.unitsA = unitsA; }
        public Integer getUnitsB() { return unitsB; }
        public void setUnitsB(Integer unitsB) { this.unitsB = unitsB; }
        public Double getPipsA() { return pipsA; }
        public void setPipsA(Double pipsA) { this.pipsA = pipsA; }
        public Double getPipsB() { return pipsB; }
        public void setPipsB(Double pipsB) { this.pipsB = pipsB; }
        public Double getPnlA() { return pnlA; }
        public void setPnlA(Double pnlA) { this.pnlA = pnlA; }
        public Double getPnlB() { return pnlB; }
        public void setPnlB(Double pnlB) { this.pnlB = pnlB; }
        public Boolean getIsOpen() { return isOpen != null && isOpen; }
        public void setIsOpen(Boolean isOpen) { this.isOpen = isOpen; }
        public Boolean getIsMarginCapped() { return isMarginCapped != null ? isMarginCapped : false; }
        public void setIsMarginCapped(Boolean isMarginCapped) { this.isMarginCapped = isMarginCapped; }
        public Integer getStoppedEntriesCount() { return stoppedEntriesCount != null ? stoppedEntriesCount : 0; }
        public void setStoppedEntriesCount(Integer stoppedEntriesCount) { this.stoppedEntriesCount = stoppedEntriesCount; }
        public Double getPeakCapitalRequired() { return peakCapitalRequired != null ? peakCapitalRequired : 0.0; }
        public void setPeakCapitalRequired(Double peakCapitalRequired) { this.peakCapitalRequired = peakCapitalRequired; }
        public Double getPeakMargin() { return peakMargin != null ? peakMargin : 0.0; }
        public void setPeakMargin(Double peakMargin) { this.peakMargin = peakMargin; }
        public Double getMaxAdverseFloat() { return maxAdverseFloat != null ? maxAdverseFloat : 0.0; }
        public void setMaxAdverseFloat(Double maxAdverseFloat) { this.maxAdverseFloat = maxAdverseFloat; }

        public String getFormattedPeakCapitalRequired() {
            if (peakCapitalRequired == null) return "0.00";
            return String.format(java.util.Locale.US, "%,.2f", peakCapitalRequired);
        }

        public String getFormattedPeakMargin() {
            if (peakMargin == null) return "0.00";
            return String.format(java.util.Locale.US, "%,.2f", peakMargin);
        }

        public String getFormattedMaxAdverseFloat() {
            if (maxAdverseFloat == null) return "0.00";
            return String.format(java.util.Locale.US, "%,.2f", maxAdverseFloat);
        }
        public Double getMarginAccountPct() { return marginAccountPct != null ? marginAccountPct : 0.0; }
        public void setMarginAccountPct(Double marginAccountPct) { this.marginAccountPct = marginAccountPct; }
        public String getFormattedMarginAccountPct() {
            if (marginAccountPct == null) return "0.0%";
            return String.format(java.util.Locale.US, "%.1f%%", marginAccountPct);
        }
        public Double getMarginIndicator() { return marginIndicator != null ? marginIndicator : 0.0; }
        public void setMarginIndicator(Double marginIndicator) { this.marginIndicator = marginIndicator; }
        public Boolean getIsSkipped() { return isSkipped != null && isSkipped; }
        public void setIsSkipped(Boolean isSkipped) { this.isSkipped = isSkipped; }
        public String getFormattedMarginIndicator() {
            if (isSkipped != null && isSkipped) return "";
            if (marginIndicator == null || marginIndicator == 0.0) return "0.0%";
            return String.format(java.util.Locale.US, "%,.1f%%", marginIndicator);
        }
        public String getFormattedPipsAWithSign() {
            if (isSkipped != null && isSkipped) return "";
            if (pipsA == null) return "0.0";
            return (pipsA > 0 ? "+" : "") + String.format(java.util.Locale.US, "%,.1f", pipsA);
        }
        public String getFormattedPipsBWithSign() {
            if (isSkipped != null && isSkipped) return "";
            if (pipsB == null) return "0.0";
            return (pipsB > 0 ? "+" : "") + String.format(java.util.Locale.US, "%,.1f", pipsB);
        }
        public String getFormattedReturnPct() {
            if (isSkipped != null && isSkipped) return "";
            if (returnPct == null) return "0.00";
            return String.format(java.util.Locale.US, "%,.2f", returnPct);
        }
        public Double getMarginA() { return marginA; }
        public void setMarginA(Double marginA) { this.marginA = marginA; }
        public Double getMarginB() { return marginB; }
        public void setMarginB(Double marginB) { this.marginB = marginB; }
        public String getFormattedMarginA() {
            if (isSkipped != null && isSkipped) return "";
            return marginA != null ? String.format(java.util.Locale.US, "%,.2f", marginA) : "0.00";
        }
        public String getFormattedMarginB() {
            if (isSkipped != null && isSkipped) return "";
            return marginB != null ? String.format(java.util.Locale.US, "%,.2f", marginB) : "0.00";
        }
        public Double getAvailableCapital() { return availableCapital; }
        public void setAvailableCapital(Double availableCapital) { this.availableCapital = availableCapital; }
        public String getFormattedAvailableCapital() {
            if (isSkipped != null && isSkipped) return "";
            return availableCapital != null ? String.format(java.util.Locale.US, "%,.2f", availableCapital) : "0.00";
        }
        public Double getAccumCapital() { return accumCapital; }
        public void setAccumCapital(Double accumCapital) { this.accumCapital = accumCapital; }
        public String getFormattedAccumCapital() {
            if (isSkipped != null && isSkipped) return "";
            return accumCapital != null ? String.format(java.util.Locale.US, "%,.2f", accumCapital) : "0.00";
        }
        public String getFormattedAllocatedCapital() {
            if (isSkipped != null && isSkipped) return "";
            return allocatedCapital != null ? String.format(java.util.Locale.US, "%,.2f", allocatedCapital) : "0.00";
        }
        public String getFormattedUnitsA() {
            if (isSkipped != null && isSkipped) return "";
            return unitsA != null ? String.format(java.util.Locale.US, "%,d", unitsA) : "0";
        }
        public String getFormattedUnitsB() {
            if (isSkipped != null && isSkipped) return "";
            return unitsB != null ? String.format(java.util.Locale.US, "%,d", unitsB) : "0";
        }
        public String getFormattedPnl() {
            if (isSkipped != null && isSkipped) return "";
            return pnl != null ? String.format(java.util.Locale.US, "%,.2f", pnl) : "0.00";
        }
        public Double getCommission() { return commission; }
        public void setCommission(Double commission) { this.commission = commission; }
        public String getFormattedCommission() {
            if (isSkipped != null && isSkipped) return "";
            if (commission == null) return "0.00";
            return String.format(java.util.Locale.US, "%,.2f", commission);
        }
        public String getFormattedPnlA() {
            return pnlA != null ? String.format(java.util.Locale.US, "%,.2f", pnlA) : "0.00";
        }
        public String getFormattedPnlB() {
            return pnlB != null ? String.format(java.util.Locale.US, "%,.2f", pnlB) : "0.00";
        }
        public boolean isSquare() {
            return signalType != null && signalType.contains("CUADRO");
        }
        public boolean isTriangle() {
            return signalType != null && signalType.contains("TRIANGULO");
        }
        public boolean isTriangleUp() {
            return signalType != null && (signalType.contains("TRIANGULO_VERDE") || signalType.contains("UP"));
        }
        public String getSignalColor() {
            if (signalType == null) return "#1e293b";
            if (signalType.contains("VERDE")) return "#15803d";
            if (signalType.contains("ROJO")) return "#dc2626";
            return "#1e293b";
        }
        public String getSignalOriginPair() {
            if (signalType == null) return "";
            String s = signalType.replace("CUADRO_VERDE", "")
                                 .replace("CUADRO_ROJO", "")
                                 .replace("TRIANGULO_VERDE", "")
                                 .replace("TRIANGULO_ROJO", "")
                                 .replace("(EN CURSO)", "")
                                 .trim();
            if (s.startsWith("(") && s.endsWith(")")) {
                s = s.substring(1, s.length() - 1).trim();
            }
            return s.isEmpty() ? signalType : s;
        }
        public boolean isLongA() {
            if (direction == null) return true;
            return direction.startsWith("LONG");
        }
        public boolean isLongB() {
            if (direction == null) return false;
            return direction.contains("/ LONG");
        }
        public String getPairAColor() {
            return isLongA() ? "#15803d" : "#dc2626";
        }
        public String getPairBColor() {
            return isLongB() ? "#15803d" : "#dc2626";
        }
    }

    public static class RealTradesSummaryDto implements java.io.Serializable {
        private int totalTrades = 0;
        private int openTrades = 0;
        private int closedTrades = 0;
        private int winningTrades = 0;
        private int losingTrades = 0;
        private double winRate = 0.0;
        private double profitFactor = 0.0;
        private double totalPnl = 0.0;
        private double totalCommission = 0.0;
        private double netProfit = 0.0;
        private double totalReturnPct = 0.0;
        private double initialCapital = 10000.0;
        private double currentCapital = 10000.0;
        private double totalMarginUsed = 0.0;
        private String accountName = "";

        public int getTotalTrades() { return totalTrades; }
        public void setTotalTrades(int totalTrades) { this.totalTrades = totalTrades; }
        public int getOpenTrades() { return openTrades; }
        public void setOpenTrades(int openTrades) { this.openTrades = openTrades; }
        public int getClosedTrades() { return closedTrades; }
        public void setClosedTrades(int closedTrades) { this.closedTrades = closedTrades; }
        public int getWinningTrades() { return winningTrades; }
        public void setWinningTrades(int winningTrades) { this.winningTrades = winningTrades; }
        public int getLosingTrades() { return losingTrades; }
        public void setLosingTrades(int losingTrades) { this.losingTrades = losingTrades; }
        public double getWinRate() { return winRate; }
        public void setWinRate(double winRate) { this.winRate = winRate; }
        public double getProfitFactor() { return profitFactor; }
        public void setProfitFactor(double profitFactor) { this.profitFactor = profitFactor; }
        public double getTotalPnl() { return totalPnl; }
        public void setTotalPnl(double totalPnl) { this.totalPnl = totalPnl; }
        public double getTotalCommission() { return totalCommission; }
        public void setTotalCommission(double totalCommission) { this.totalCommission = totalCommission; }
        public double getNetProfit() { return netProfit; }
        public void setNetProfit(double netProfit) { this.netProfit = netProfit; }
        public double getTotalReturnPct() { return totalReturnPct; }
        public void setTotalReturnPct(double totalReturnPct) { this.totalReturnPct = totalReturnPct; }
        public double getInitialCapital() { return initialCapital; }
        public void setInitialCapital(double initialCapital) { this.initialCapital = initialCapital; }
        public double getCurrentCapital() { return currentCapital; }
        public void setCurrentCapital(double currentCapital) { this.currentCapital = currentCapital; }
        public double getTotalMarginUsed() { return totalMarginUsed; }
        public void setTotalMarginUsed(double totalMarginUsed) { this.totalMarginUsed = totalMarginUsed; }
        public String getAccountName() { return accountName; }
        public void setAccountName(String accountName) { this.accountName = accountName; }

        public String getFormattedNetProfit() { return String.format(java.util.Locale.US, "%,.2f", netProfit); }
        public String getFormattedTotalPnl() { return String.format(java.util.Locale.US, "%,.2f", totalPnl); }
        public String getFormattedTotalCommission() { return String.format(java.util.Locale.US, "%,.2f", totalCommission); }
        public String getFormattedCurrentCapital() { return String.format(java.util.Locale.US, "%,.2f", currentCapital); }
        public String getFormattedInitialCapital() { return String.format(java.util.Locale.US, "%,.2f", initialCapital); }
        public String getFormattedTotalMarginUsed() { return String.format(java.util.Locale.US, "%,.2f", totalMarginUsed); }

        private String startDate = "-";
        private String endDate = "-";
        private int totalDays = 0;
        private int totalCycles = 0;
        private String ratioTimeframe = "1h";
        private int ratioEmaRapida = 2;
        private int ratioEmaLenta = 15;
        private boolean ratioOperar = false;

        public String getStartDate() { return startDate; }
        public void setStartDate(String startDate) { this.startDate = startDate; }
        public String getEndDate() { return endDate; }
        public void setEndDate(String endDate) { this.endDate = endDate; }
        public int getTotalDays() { return totalDays; }
        public void setTotalDays(int totalDays) { this.totalDays = totalDays; }
        public int getTotalCycles() { return totalCycles; }
        public void setTotalCycles(int totalCycles) { this.totalCycles = totalCycles; }
        public String getRatioTimeframe() { return ratioTimeframe; }
        public void setRatioTimeframe(String ratioTimeframe) { this.ratioTimeframe = ratioTimeframe; }
        public int getRatioEmaRapida() { return ratioEmaRapida; }
        public void setRatioEmaRapida(int ratioEmaRapida) { this.ratioEmaRapida = ratioEmaRapida; }
        public int getRatioEmaLenta() { return ratioEmaLenta; }
        public void setRatioEmaLenta(int ratioEmaLenta) { this.ratioEmaLenta = ratioEmaLenta; }
        public boolean isRatioOperar() { return ratioOperar; }
        public void setRatioOperar(boolean ratioOperar) { this.ratioOperar = ratioOperar; }

        private double avgCycleHours = 0.0;
        private double avgCycleDays = 0.0;

        public double getAvgCycleHours() { return avgCycleHours; }
        public void setAvgCycleHours(double avgCycleHours) { this.avgCycleHours = avgCycleHours; }
        public double getAvgCycleDays() { return avgCycleDays; }
        public void setAvgCycleDays(double avgCycleDays) { this.avgCycleDays = avgCycleDays; }

        public String getFormattedAvgCycleTime() {
            if (totalCycles <= 0) {
                return "-";
            }
            String tf = (ratioTimeframe != null && !ratioTimeframe.trim().isEmpty()) ? ratioTimeframe.toLowerCase().trim() : "1h";
            if (tf.contains("d") || tf.contains("day") || tf.contains("dia")) {
                double daysVal = avgCycleDays > 0 ? avgCycleDays : ((double) totalDays / totalCycles);
                if (Math.abs(daysVal - Math.round(daysVal)) < 0.05) {
                    return String.format(java.util.Locale.US, "%d %s", Math.round(daysVal), Math.round(daysVal) == 1 ? "Día" : "Días");
                }
                return String.format(java.util.Locale.US, "%.1f Días", daysVal);
            } else {
                double hrsVal = avgCycleHours > 0 ? avgCycleHours : (((double) totalDays * 24.0) / totalCycles);
                if (Math.abs(hrsVal - Math.round(hrsVal)) < 0.05) {
                    return String.format(java.util.Locale.US, "%d %s", Math.round(hrsVal), Math.round(hrsVal) == 1 ? "hora" : "horas");
                }
                return String.format(java.util.Locale.US, "%.1f horas", hrsVal);
            }
        }
    }

    public static class RealTradeItemDto implements java.io.Serializable {
        private Integer idTrade;
        private Integer idCuenta;
        private String strategy = "";
        private String setup = "";
        private String symbol = "";
        private String status = "OPEN";
        private String direction = "";
        private String intervalo = "";
        private double size = 0.0;
        private Double entryPrice;
        private Double exitPrice;
        private Double currentPrice;
        private double pnl = 0.0;
        private double commission = 0.0;
        private double netPnl = 0.0;
        private double marginUsed = 0.0;
        private String ticketId = "";
        private String openTime = "";
        private String closeTime = "";
        private boolean isWin = true;
        private int cycleNum = 1;
        private boolean isSubtotal = false;
        private boolean subtotal = false;
        private int tradeCount = 0;
        private boolean isCobertura = false;
        private Integer tradeNum;

        public Integer getTradeNum() {
            return tradeNum != null ? tradeNum : (cycleNum > 0 ? cycleNum : null);
        }
        public void setTradeNum(Integer tradeNum) {
            this.tradeNum = tradeNum;
        }

        public boolean isCobertura() {
            return isCobertura || (strategy != null && strategy.toUpperCase().contains("COBERTURA"));
        }
        public boolean getIsCobertura() {
            return isCobertura();
        }
        public void setIsCobertura(boolean isCobertura) {
            this.isCobertura = isCobertura;
        }

        public boolean isSubtotal() { return subtotal || isSubtotal; }
        public boolean getIsSubtotal() { return subtotal || isSubtotal; }
        public boolean isIsSubtotal() { return subtotal || isSubtotal; }
        public boolean getSubtotal() { return subtotal || isSubtotal; }
        public void setSubtotal(boolean subtotal) { this.subtotal = subtotal; this.isSubtotal = subtotal; }
        public void setIsSubtotal(boolean isSubtotal) { this.isSubtotal = isSubtotal; this.subtotal = isSubtotal; }
        public int getTradeCount() { return tradeCount; }
        public void setTradeCount(int tradeCount) { this.tradeCount = tradeCount; }

        public int getCycleNum() { return cycleNum; }
        public void setCycleNum(int cycleNum) { this.cycleNum = cycleNum; }

        public Integer getIdTrade() { return idTrade; }
        public void setIdTrade(Integer idTrade) { this.idTrade = idTrade; }
        public Integer getIdCuenta() { return idCuenta; }
        public void setIdCuenta(Integer idCuenta) { this.idCuenta = idCuenta; }
        public String getStrategy() { return strategy; }
        public void setStrategy(String strategy) { this.strategy = strategy; }
        public String getSetup() { return setup; }
        public void setSetup(String setup) { this.setup = setup; }
        public String getSymbol() { return symbol; }
        public void setSymbol(String symbol) { this.symbol = symbol; }
        public String getStatus() { return status; }
        public void setStatus(String status) { this.status = status; }
        public String getDirection() { return direction; }
        public void setDirection(String direction) { this.direction = direction; }
        public String getIntervalo() { return intervalo; }
        public void setIntervalo(String intervalo) { this.intervalo = intervalo; }
        public double getSize() { return size; }
        public void setSize(double size) { this.size = size; }
        public Double getEntryPrice() { return entryPrice; }
        public void setEntryPrice(Double entryPrice) { this.entryPrice = entryPrice; }
        public Double getCurrentPrice() { return currentPrice; }
        public void setCurrentPrice(Double currentPrice) { this.currentPrice = currentPrice; }
        public String getFormattedCurrentPrice() { return currentPrice != null ? String.format(java.util.Locale.US, "%,.6f", currentPrice) : "-"; }
        public String getFormattedPriceDisplay() {
            if (isOpen()) {
                return currentPrice != null ? String.format(java.util.Locale.US, "%,.6f", currentPrice) : getFormattedEntryPrice();
            } else {
                return exitPrice != null ? String.format(java.util.Locale.US, "%,.6f", exitPrice) : "-";
            }
        }
        public Double getExitPrice() { return exitPrice; }
        public void setExitPrice(Double exitPrice) { this.exitPrice = exitPrice; }
        public double getPnl() { return pnl; }
        public void setPnl(double pnl) { this.pnl = pnl; }
        public double getCommission() { return commission; }
        public void setCommission(double commission) { this.commission = commission; }
        public double getNetPnl() { return netPnl; }
        public void setNetPnl(double netPnl) { this.netPnl = netPnl; }
        public double getMarginUsed() { return marginUsed; }
        public void setMarginUsed(double marginUsed) { this.marginUsed = marginUsed; }
        public String getTicketId() { return ticketId; }
        public void setTicketId(String ticketId) { this.ticketId = ticketId; }
        public String getOpenTime() { return openTime; }
        public void setOpenTime(String openTime) { this.openTime = openTime; }
        public String getCloseTime() { return closeTime; }
        public void setCloseTime(String closeTime) { this.closeTime = closeTime; }
        public boolean isWin() { return isWin; }
        public void setWin(boolean isWin) { this.isWin = isWin; }

        public boolean isBuy() {
            return direction != null && (direction.equalsIgnoreCase("LARGO") || direction.equalsIgnoreCase("BUY"));
        }
        public String getDirectionColor() {
            return isBuy() ? "#15803d" : "#dc2626";
        }
        public boolean isOpen() {
            return "OPEN".equalsIgnoreCase(status);
        }
        public String getStatusColor() {
            if (isOpen()) return "#0284c7";
            return netPnl >= 0 ? "#15803d" : "#dc2626";
        }
        public String getStatusLabel() {
            if (isOpen()) return "EN CURSO";
            return "CERRADO";
        }
        public String getPnlColor() {
            return netPnl >= 0 ? "#166534" : "#dc2626";
        }

        public String getFormattedSize() { return ActiveCycleSummaryDto.formatSizeDisplay(size); }
        public String getFormattedEntryPrice() { return entryPrice != null ? String.format(java.util.Locale.US, "%,.6f", entryPrice) : "-"; }
        public String getFormattedExitPrice() {
            if (isOpen()) {
                if (currentPrice != null) return String.format(java.util.Locale.US, "%,.6f", currentPrice);
                if (exitPrice != null) return String.format(java.util.Locale.US, "%,.6f", exitPrice);
                return "-";
            }
            return exitPrice != null ? String.format(java.util.Locale.US, "%,.6f", exitPrice) : "-";
        }
        public String getFormattedPnl() { return String.format(java.util.Locale.US, "%,.2f", pnl); }
        public String getFormattedNetPnl() { return String.format(java.util.Locale.US, "%,.2f", netPnl); }
        public String getFormattedMarginUsed() { return String.format(java.util.Locale.US, "%,.2f", marginUsed); }
        public String getFormattedMarginWithDollar() {
            return String.format(java.util.Locale.US, "$%,.2f", marginUsed);
        }
        public String getFormattedPnlWithDollar() {
            if (pnl >= 0) {
                return String.format(java.util.Locale.US, "+$%,.2f", pnl);
            } else {
                return String.format(java.util.Locale.US, "-$%,.2f", Math.abs(pnl));
            }
        }
        private double volumeRatio = 0.0;
        private String volumeColor = "#16a34a";
        private String volumeBgColor = "rgba(22, 163, 74, 0.12)";
        private String volumeBorderColor = "rgba(22, 163, 74, 0.35)";

        public double getVolumeRatio() { return volumeRatio; }
        public void setVolumeRatio(double volumeRatio) { this.volumeRatio = volumeRatio; }
        public String getVolumeColor() { return volumeColor; }
        public void setVolumeColor(String volumeColor) { this.volumeColor = volumeColor; }
        public String getVolumeBgColor() { return volumeBgColor; }
        public void setVolumeBgColor(String volumeBgColor) { this.volumeBgColor = volumeBgColor; }
        public String getVolumeBorderColor() { return volumeBorderColor; }
        public void setVolumeBorderColor(String volumeBorderColor) { this.volumeBorderColor = volumeBorderColor; }

        public String getFormattedCommission() { return String.format(java.util.Locale.US, "%,.2f", commission); }
    }

    public static class CycleSubtotalDto implements java.io.Serializable {
        private int cycleNum = 0;
        private double totalCommission = 0.0;
        private double netPnl = 0.0;
        private double totalSize = 0.0;
        private boolean open = false;
        private int tradeCount = 0;

        public int getCycleNum() { return cycleNum; }
        public void setCycleNum(int cycleNum) { this.cycleNum = cycleNum; }
        public double getTotalCommission() { return totalCommission; }
        public void setTotalCommission(double totalCommission) { this.totalCommission = totalCommission; }
        public double getNetPnl() { return netPnl; }
        public void setNetPnl(double netPnl) { this.netPnl = netPnl; }
        public double getTotalSize() { return totalSize; }
        public void setTotalSize(double totalSize) { this.totalSize = totalSize; }
        public boolean isOpen() { return open; }
        public void setOpen(boolean open) { this.open = open; }
        public int getTradeCount() { return tradeCount; }
        public void setTradeCount(int tradeCount) { this.tradeCount = tradeCount; }

        public String getStatusLabel() { return open ? "EN CURSO" : "CERRADO"; }
        public String getFormattedCommission() { return String.format(java.util.Locale.US, "%,.2f", totalCommission); }
        public String getFormattedNetPnl() { return String.format(java.util.Locale.US, "%,.2f", netPnl); }
    }

    

    // --- Campos y DTOs para el Backtest de Señales Gráficas de Cruces EMA ---
    private SignalBacktestMetricsDto signalBtTrianglesMetrics = new SignalBacktestMetricsDto();
    private SignalBacktestMetricsDto signalBtCombinedMetrics = new SignalBacktestMetricsDto();
    private List<SignalTradeDto> signalBtTrianglesTrades = new ArrayList<>();
    private List<SignalTradeDto> signalBtCombinedTrades = new ArrayList<>();
    private List<SignalTradeDto> signalBtTradesList = new ArrayList<>();
    private String signalBtStrategySelected = "COMBINED";
    private String signalBtComparisonCurveJson = "{}";
    private String signalBtHistoryJson = "[]";
    private String signalBtTradesJson = "[]";
    private List<ActiveCycleSummaryDto> allActiveCycles = new ArrayList<>();

    // Estado real consolidado del Indicador de Margen de la cuenta en el broker
    private Double accountRealCapital = 0.0;
    private Double accountRealTotalMargin = 0.0;
    private Double accountRealEquity = 0.0;
    private Double accountRealFloatingPnl = 0.0;
    private Double accountRealMarginIndicator = 0.0;
    private Double accountRealMinMargin = 200.0;
    private Boolean accountRealCanOperate = true;

    // Parámetros y periodo efectivo evaluados en el Backtest de Cruces EMA
    private String signalBtTimeframe = "1h";
    private Integer signalBtDays = 120;
    private String signalBtStartDate = "-";
    private String signalBtEndDate = "-";
    private Integer signalBtTotalBars = 0;
    private Integer signalBtTotalDays = 0;
    private Integer signalBtEmaRapida = 2;
    private Boolean signalBtOperar = true;
    private Integer signalBtTotalCycles = 0;
    private Double signalBtAvgCycleHours = 0.0;
    private Double signalBtAvgCycleDays = 0.0;
    private Double signalBtFixedMinA;
    private Double signalBtFixedMaxA;
    private Double signalBtFixedMinB;
    private Double signalBtFixedMaxB;
    private String signalBtCalibStartDate;
    private String signalBtCalibEndDate;

    public Double getSignalBtFixedMinA() { return signalBtFixedMinA; }
    public void setSignalBtFixedMinA(Double signalBtFixedMinA) { this.signalBtFixedMinA = signalBtFixedMinA; }
    public Double getSignalBtFixedMaxA() { return signalBtFixedMaxA; }
    public void setSignalBtFixedMaxA(Double signalBtFixedMaxA) { this.signalBtFixedMaxA = signalBtFixedMaxA; }
    public Double getSignalBtFixedMinB() { return signalBtFixedMinB; }
    public void setSignalBtFixedMinB(Double signalBtFixedMinB) { this.signalBtFixedMinB = signalBtFixedMinB; }
    public Double getSignalBtFixedMaxB() { return signalBtFixedMaxB; }
    public void setSignalBtFixedMaxB(Double signalBtFixedMaxB) { this.signalBtFixedMaxB = signalBtFixedMaxB; }
    public String getSignalBtCalibStartDate() { return signalBtCalibStartDate; }
    public void setSignalBtCalibStartDate(String signalBtCalibStartDate) { this.signalBtCalibStartDate = signalBtCalibStartDate; }
    public String getSignalBtCalibEndDate() { return signalBtCalibEndDate; }
    public void setSignalBtCalibEndDate(String signalBtCalibEndDate) { this.signalBtCalibEndDate = signalBtCalibEndDate; }

    // --- Movimientos Reales de la Estrategia (tabla trades) ---
    private RealTradesSummaryDto realTradesSummary = new RealTradesSummaryDto();
    private List<RealTradeItemDto> realTradesList = new ArrayList<>();
    private String realTradesEquityCurveJson = "[]";
    private String realTradesJson = "[]";

    public RealTradesSummaryDto getRealTradesSummary() { return realTradesSummary; }
    public void setRealTradesSummary(RealTradesSummaryDto realTradesSummary) { this.realTradesSummary = realTradesSummary; }
    public List<RealTradeItemDto> getRealTradesList() { return realTradesList; }
    public String getRealTradesJson() { return realTradesJson != null ? realTradesJson : "[]"; }
    public void setRealTradesJson(String realTradesJson) { this.realTradesJson = realTradesJson; }

    private java.util.Date realTradesStartDate;
    private java.util.Date realTradesEndDate;
    private boolean realTradesAllHistory = false;

    public void initRealTradesDates() {
        java.util.Calendar cal = java.util.Calendar.getInstance();
        cal.set(java.util.Calendar.DAY_OF_MONTH, 1);
        cal.set(java.util.Calendar.HOUR_OF_DAY, 0);
        cal.set(java.util.Calendar.MINUTE, 0);
        cal.set(java.util.Calendar.SECOND, 0);
        cal.set(java.util.Calendar.MILLISECOND, 0);
        this.realTradesStartDate = cal.getTime();
        this.realTradesEndDate = new java.util.Date();
        this.realTradesAllHistory = false;
    }

    public java.util.Date getRealTradesStartDate() {
        if (realTradesStartDate == null && !realTradesAllHistory) {
            initRealTradesDates();
        }
        return realTradesStartDate;
    }
    public void setRealTradesStartDate(java.util.Date realTradesStartDate) {
        this.realTradesStartDate = realTradesStartDate;
    }

    public java.util.Date getRealTradesEndDate() {
        if (realTradesEndDate == null && !realTradesAllHistory) {
            initRealTradesDates();
        }
        return realTradesEndDate;
    }
    public void setRealTradesEndDate(java.util.Date realTradesEndDate) {
        this.realTradesEndDate = realTradesEndDate;
    }

    public boolean isRealTradesAllHistory() {
        return realTradesAllHistory;
    }
    public void setRealTradesAllHistory(boolean realTradesAllHistory) {
        this.realTradesAllHistory = realTradesAllHistory;
    }

    public void setMovimientosFilterMesActual() {
        initRealTradesDates();
        loadRealTradesMovimientos();
    }

    public void setMovimientosFilterTodo() {
        this.realTradesAllHistory = true;
        this.realTradesStartDate = null;
        this.realTradesEndDate = null;
        loadRealTradesMovimientos();
    }

    private Map<Integer, CycleSubtotalDto> cycleSubtotals = new HashMap<>();

    public Map<Integer, CycleSubtotalDto> getCycleSubtotals() { return cycleSubtotals; }
    public CycleSubtotalDto getCycleSubtotal(int cycleNum) {
        return cycleSubtotals.getOrDefault(cycleNum, new CycleSubtotalDto());
    }

    public org.primefaces.model.StreamedContent getExcelFile() {
        if (selectedPair == null || selectedPair.isEmpty() || selectedPair2 == null || selectedPair2.trim().isEmpty()) {
            return null;
        }
        try {
            java.text.SimpleDateFormat sdf = new java.text.SimpleDateFormat("yyyy-MM-dd HH:mm:ss");
            String dateParams = "";
            if (getRealTradesStartDate() != null) {
                java.util.Calendar c1 = java.util.Calendar.getInstance();
                c1.setTime(getRealTradesStartDate());
                c1.set(java.util.Calendar.HOUR_OF_DAY, 0);
                c1.set(java.util.Calendar.MINUTE, 0);
                c1.set(java.util.Calendar.SECOND, 0);
                dateParams += "&startDate=" + java.net.URLEncoder.encode(sdf.format(c1.getTime()), "UTF-8");
            }
            if (getRealTradesEndDate() != null) {
                java.util.Calendar c2 = java.util.Calendar.getInstance();
                c2.setTime(getRealTradesEndDate());
                c2.set(java.util.Calendar.HOUR_OF_DAY, 23);
                c2.set(java.util.Calendar.MINUTE, 59);
                c2.set(java.util.Calendar.SECOND, 59);
                dateParams += "&endDate=" + java.net.URLEncoder.encode(sdf.format(c2.getTime()), "UTF-8");
            }

            String url = String.format(
                    "%s/api/v1/trades/movimientos-excel/%s?pairB=%s%s%s",
                    backendUrl,
                    java.net.URLEncoder.encode(selectedPair, "UTF-8"),
                    java.net.URLEncoder.encode(selectedPair2, "UTF-8"),
                    (selectedAccountId != null ? "&idCuenta=" + selectedAccountId : ""),
                    dateParams);

            log.info("Descargando archivo Excel de movimientos desde backend: {}", url);
            RestTemplate restTemplate = SHARED_REST_TEMPLATE;
            byte[] bytes = restTemplate.getForObject(url, byte[].class);

            if (bytes == null || bytes.length == 0) {
                log.warn("El backend retornó 0 bytes para la exportación de Excel.");
                return null;
            }

            String cleanA = selectedPair.replace("/", "").replace(" ", "");
            String cleanB = selectedPair2.replace("/", "").replace(" ", "");
            String filename = String.format("movimientos_%s_%s.xlsx", cleanA, cleanB);

            return org.primefaces.model.DefaultStreamedContent.builder()
                    .name(filename)
                    .contentType("application/vnd.openxmlformats-officedocument.spreadsheetml.sheet")
                    .stream(() -> new java.io.ByteArrayInputStream(bytes))
                    .build();
        } catch (Exception e) {
            log.error("Error al generar descarga de Excel: {}", e.getMessage(), e);
            return null;
        }
    }

    public String getExcelExportUrl() {
        if (selectedPair == null || selectedPair.isEmpty() || selectedPair2 == null || selectedPair2.trim().isEmpty()) {
            return "#";
        }
        try {
            java.text.SimpleDateFormat sdf = new java.text.SimpleDateFormat("yyyy-MM-dd HH:mm:ss");
            String dateParams = "";
            if (getRealTradesStartDate() != null) {
                java.util.Calendar c1 = java.util.Calendar.getInstance();
                c1.setTime(getRealTradesStartDate());
                c1.set(java.util.Calendar.HOUR_OF_DAY, 0);
                c1.set(java.util.Calendar.MINUTE, 0);
                c1.set(java.util.Calendar.SECOND, 0);
                dateParams += "&startDate=" + java.net.URLEncoder.encode(sdf.format(c1.getTime()), "UTF-8");
            }
            if (getRealTradesEndDate() != null) {
                java.util.Calendar c2 = java.util.Calendar.getInstance();
                c2.setTime(getRealTradesEndDate());
                c2.set(java.util.Calendar.HOUR_OF_DAY, 23);
                c2.set(java.util.Calendar.MINUTE, 59);
                c2.set(java.util.Calendar.SECOND, 59);
                dateParams += "&endDate=" + java.net.URLEncoder.encode(sdf.format(c2.getTime()), "UTF-8");
            }
            return String.format(
                    "%s/api/v1/trades/movimientos-excel/%s?pairB=%s%s%s",
                    backendUrl,
                    java.net.URLEncoder.encode(selectedPair, "UTF-8"),
                    java.net.URLEncoder.encode(selectedPair2, "UTF-8"),
                    (selectedAccountId != null ? "&idCuenta=" + selectedAccountId : ""),
                    dateParams);
        } catch (Exception e) {
            return "#";
        }
    }
    public void setRealTradesList(List<RealTradeItemDto> realTradesList) { this.realTradesList = realTradesList; }
    public String getRealTradesEquityCurveJson() { return realTradesEquityCurveJson; }
    public void setRealTradesEquityCurveJson(String realTradesEquityCurveJson) { this.realTradesEquityCurveJson = realTradesEquityCurveJson; }

    public Double getTotalActiveMargin() {
        double sum = 0.0;
        if (allActiveCycles != null) {
            for (ActiveCycleSummaryDto c : allActiveCycles) {
                sum += c.getTotalMargin();
            }
        }
        return sum;
    }

    public Double getTotalActivePnl() {
        double sum = 0.0;
        if (allActiveCycles != null) {
            for (ActiveCycleSummaryDto c : allActiveCycles) {
                sum += c.getTotalPnl();
            }
        }
        return sum;
    }

    public Double getTotalActiveCapital() {
        double cuentaCap = (getSelectedAccountCapital() != null) ? getSelectedAccountCapital() : 0.0;
        return cuentaCap + getTotalActiveMargin();
    }

    public Double getTotalActiveEquity() {
        return getTotalActiveCapital() + getTotalActivePnl();
    }

    public Double getMarginIndicator() {
        if (accountRealMarginIndicator != null && accountRealMarginIndicator > 0.0) {
            return accountRealMarginIndicator;
        }
        double margin = getTotalActiveMargin();
        if (margin > 0) {
            return (getTotalActiveEquity() / margin) * 100.0;
        }
        return 0.0;
    }

    // --- Sumatorias específicas de la Sección 3 para RIDER ---
    public Double getCartTotalActiveMargin() {
        double sum = 0.0;
        if (cartActiveCycles != null) {
            for (ActiveCycleSummaryDto c : cartActiveCycles) {
                sum += c.getTotalMargin();
            }
        }
        return sum;
    }

    public Double getCartTotalActivePnl() {
        double sum = 0.0;
        if (cartActiveCycles != null) {
            for (ActiveCycleSummaryDto c : cartActiveCycles) {
                sum += c.getTotalPnl();
            }
        }
        return sum;
    }

    public Double getCartTotalActiveCapital() {
        double cuentaCap = (getSelectedAccountCapital() != null) ? getSelectedAccountCapital() : 0.0;
        return cuentaCap + getCartTotalActiveMargin();
    }

    public Double getCartTotalActiveEquity() {
        return getCartTotalActiveCapital() + getCartTotalActivePnl();
    }

    public Double getCartMarginIndicator() {
        if (accountRealMarginIndicator != null && accountRealMarginIndicator > 0.0) {
            return accountRealMarginIndicator;
        }
        double margin = getCartTotalActiveMargin();
        if (margin > 0) {
            return (getCartTotalActiveEquity() / margin) * 100.0;
        }
        return 0.0;
    }

    public String getFormattedCartTotalActiveCapital() {
        return String.format(java.util.Locale.US, "%,.2f", getCartTotalActiveCapital());
    }

    public String getFormattedCartTotalActiveMargin() {
        return String.format(java.util.Locale.US, "%,.2f", getCartTotalActiveMargin());
    }

    public String getFormattedCartTotalActivePnl() {
        return String.format(java.util.Locale.US, "%,.2f", Math.abs(getCartTotalActivePnl()));
    }

    public String getCartTotalActivePnlSign() {
        return (getCartTotalActivePnl() >= 0) ? "+" : "-";
    }

    public String getCartTotalActivePnlColor() {
        return (getCartTotalActivePnl() >= 0) ? "#15803d" : "#b91c1c";
    }

    public String getFormattedCartTotalActiveEquity() {
        return String.format(java.util.Locale.US, "%,.2f", getCartTotalActiveEquity());
    }

    public String getFormattedCartMarginIndicator() {
        return String.format(java.util.Locale.US, "%,.1f", getCartMarginIndicator());
    }

    public String getFormattedTotalActiveCapital() {
        return String.format(java.util.Locale.US, "%,.2f", getTotalActiveCapital());
    }

    public String getFormattedTotalActiveMargin() {
        return String.format(java.util.Locale.US, "%,.2f", getTotalActiveMargin());
    }

    public String getFormattedTotalActivePnl() {
        return String.format(java.util.Locale.US, "%,.2f", Math.abs(getTotalActivePnl()));
    }

    public String getTotalActivePnlSign() {
        return (getTotalActivePnl() >= 0) ? "+" : "-";
    }

    public String getTotalActivePnlColor() {
        return (getTotalActivePnl() >= 0) ? "#15803d" : "#b91c1c";
    }

    public String getFormattedTotalActiveEquity() {
        return String.format(java.util.Locale.US, "%,.2f", getTotalActiveEquity());
    }

    public String getFormattedMarginIndicator() {
        return String.format(java.util.Locale.US, "%,.1f", getMarginIndicator());
    }

    public Double getAccountRealCapital() { return accountRealCapital != null ? accountRealCapital : 0.0; }
    public Double getAccountRealTotalMargin() { return accountRealTotalMargin != null ? accountRealTotalMargin : 0.0; }
    public Double getAccountRealEquity() { return accountRealEquity != null ? accountRealEquity : 0.0; }
    public Double getAccountRealFloatingPnl() { return accountRealFloatingPnl != null ? accountRealFloatingPnl : 0.0; }
    public Double getAccountRealMarginIndicator() {
        if (accountRealMarginIndicator != null && accountRealMarginIndicator > 0.0) {
            return accountRealMarginIndicator;
        }
        return getMarginIndicator();
    }
    public Double getAccountRealMinMargin() { return accountRealMinMargin != null ? accountRealMinMargin : 200.0; }
    public Boolean getAccountRealCanOperate() { return accountRealCanOperate != null ? accountRealCanOperate : true; }

    public String getFormattedAccountRealCapital() {
        return String.format(java.util.Locale.US, "%,.2f", getAccountRealCapital());
    }
    public String getFormattedAccountRealTotalMargin() {
        return String.format(java.util.Locale.US, "%,.2f", getAccountRealTotalMargin());
    }
    public String getFormattedAccountRealEquity() {
        return String.format(java.util.Locale.US, "%,.2f", getAccountRealEquity());
    }
    public String getFormattedAccountRealMarginIndicator() {
        return String.format(java.util.Locale.US, "%,.1f", getAccountRealMarginIndicator());
    }

    public List<ActiveCycleSummaryDto> getAllActiveCycles() { return allActiveCycles; }
    public void setAllActiveCycles(List<ActiveCycleSummaryDto> allActiveCycles) { this.allActiveCycles = allActiveCycles; }

    public SignalBacktestMetricsDto getSignalBtTrianglesMetrics() { return signalBtTrianglesMetrics; }
    public void setSignalBtTrianglesMetrics(SignalBacktestMetricsDto signalBtTrianglesMetrics) { this.signalBtTrianglesMetrics = signalBtTrianglesMetrics; }
    public SignalBacktestMetricsDto getSignalBtCombinedMetrics() { return signalBtCombinedMetrics; }
    public void setSignalBtCombinedMetrics(SignalBacktestMetricsDto signalBtCombinedMetrics) { this.signalBtCombinedMetrics = signalBtCombinedMetrics; }
    public List<SignalTradeDto> getSignalBtTrianglesTrades() { return signalBtTrianglesTrades; }
    public void setSignalBtTrianglesTrades(List<SignalTradeDto> signalBtTrianglesTrades) { this.signalBtTrianglesTrades = signalBtTrianglesTrades; }
    public List<SignalTradeDto> getSignalBtCombinedTrades() { return signalBtCombinedTrades; }
    public void setSignalBtCombinedTrades(List<SignalTradeDto> signalBtCombinedTrades) { this.signalBtCombinedTrades = signalBtCombinedTrades; }
    public List<SignalTradeDto> getSignalBtTradesList() { return signalBtTradesList; }
    public void setSignalBtTradesList(List<SignalTradeDto> signalBtTradesList) { this.signalBtTradesList = signalBtTradesList; }
    public String getSignalBtStrategySelected() { return signalBtStrategySelected; }
    public void setSignalBtStrategySelected(String signalBtStrategySelected) {
        this.signalBtStrategySelected = signalBtStrategySelected;
        if ("TRIANGLES".equals(signalBtStrategySelected)) {
            this.signalBtTradesList = this.signalBtTrianglesTrades;
        } else {
            this.signalBtTradesList = this.signalBtCombinedTrades;
        }
        try {
            this.signalBtTradesJson = new com.fasterxml.jackson.databind.ObjectMapper().writeValueAsString(this.signalBtTradesList);
        } catch (Exception e) {}
    }
    public String getSignalBtComparisonCurveJson() { return signalBtComparisonCurveJson; }
    public String getSignalBtTradesJson() { return signalBtTradesJson; }
    public void setSignalBtTradesJson(String signalBtTradesJson) { this.signalBtTradesJson = signalBtTradesJson; }

    public String getSignalBtHistoryJson() { return signalBtHistoryJson; }

    public String getSignalBtTimeframe() { return signalBtTimeframe; }
    public void setSignalBtTimeframe(String signalBtTimeframe) { this.signalBtTimeframe = signalBtTimeframe; }
    public Integer getSignalBtDays() { return signalBtDays; }
    public void setSignalBtDays(Integer signalBtDays) { this.signalBtDays = signalBtDays; }
    public String getSignalBtStartDate() { return signalBtStartDate; }
    public void setSignalBtStartDate(String signalBtStartDate) { this.signalBtStartDate = signalBtStartDate; }
    public String getSignalBtEndDate() { return signalBtEndDate; }
    public void setSignalBtEndDate(String signalBtEndDate) { this.signalBtEndDate = signalBtEndDate; }
    public Integer getSignalBtTotalBars() { return signalBtTotalBars; }
    public void setSignalBtTotalBars(Integer signalBtTotalBars) { this.signalBtTotalBars = signalBtTotalBars; }
    public Integer getSignalBtTotalDays() { return signalBtTotalDays; }
    public void setSignalBtTotalDays(Integer signalBtTotalDays) { this.signalBtTotalDays = signalBtTotalDays; }
    public Integer getSignalBtEmaRapida() { return signalBtEmaRapida; }
    public void setSignalBtEmaRapida(Integer signalBtEmaRapida) { this.signalBtEmaRapida = signalBtEmaRapida; }
    public Boolean getSignalBtOperar() { return signalBtOperar != null ? signalBtOperar : (this.operar != null ? this.operar : false); }
    public void setSignalBtOperar(Boolean signalBtOperar) { this.signalBtOperar = signalBtOperar; }
    public Integer getSignalBtTotalCycles() { return signalBtTotalCycles; }
    public void setSignalBtTotalCycles(Integer signalBtTotalCycles) { this.signalBtTotalCycles = signalBtTotalCycles; }
    public Double getSignalBtAvgCycleHours() { return signalBtAvgCycleHours; }
    public void setSignalBtAvgCycleHours(Double signalBtAvgCycleHours) { this.signalBtAvgCycleHours = signalBtAvgCycleHours; }
    public Double getSignalBtAvgCycleDays() { return signalBtAvgCycleDays; }
    public void setSignalBtAvgCycleDays(Double signalBtAvgCycleDays) { this.signalBtAvgCycleDays = signalBtAvgCycleDays; }

    public String getSignalBtFormattedAvgCycleTime() {
        if (signalBtTotalCycles == null || signalBtTotalCycles <= 0) {
            return "-";
        }
        String tf = (signalBtTimeframe != null && !signalBtTimeframe.trim().isEmpty())
                ? signalBtTimeframe.toLowerCase().trim()
                : (timeframe != null ? timeframe.toLowerCase().trim() : "1h");

        if (tf.contains("d") || tf.contains("day") || tf.contains("dia")) {
            double daysVal = (signalBtAvgCycleDays != null && signalBtAvgCycleDays > 0)
                    ? signalBtAvgCycleDays
                    : ((signalBtTotalDays != null ? (double) signalBtTotalDays : 0.0) / signalBtTotalCycles);
            if (Math.abs(daysVal - Math.round(daysVal)) < 0.05) {
                return String.format(java.util.Locale.US, "%d %s", Math.round(daysVal), Math.round(daysVal) == 1 ? "Día" : "Días");
            }
            return String.format(java.util.Locale.US, "%.1f Días", daysVal);
        } else if (tf.contains("w") || tf.contains("week") || tf.contains("sem")) {
            double daysVal = (signalBtAvgCycleDays != null && signalBtAvgCycleDays > 0)
                    ? signalBtAvgCycleDays
                    : ((signalBtTotalDays != null ? (double) signalBtTotalDays : 0.0) / signalBtTotalCycles);
            double weeksVal = daysVal / 7.0;
            if (Math.abs(weeksVal - Math.round(weeksVal)) < 0.05) {
                return String.format(java.util.Locale.US, "%d %s", Math.round(weeksVal), Math.round(weeksVal) == 1 ? "Semana" : "Semanas");
            }
            return String.format(java.util.Locale.US, "%.1f Semanas", weeksVal);
        } else if (tf.contains("month") || tf.contains("mes")) {
            double daysVal = (signalBtAvgCycleDays != null && signalBtAvgCycleDays > 0)
                    ? signalBtAvgCycleDays
                    : ((signalBtTotalDays != null ? (double) signalBtTotalDays : 0.0) / signalBtTotalCycles);
            double monthsVal = daysVal / 30.0;
            if (Math.abs(monthsVal - Math.round(monthsVal)) < 0.05) {
                return String.format(java.util.Locale.US, "%d %s", Math.round(monthsVal), Math.round(monthsVal) == 1 ? "Mes" : "Meses");
            }
            return String.format(java.util.Locale.US, "%.1f Meses", monthsVal);
        } else {
            double hrsVal = (signalBtAvgCycleHours != null && signalBtAvgCycleHours > 0)
                    ? signalBtAvgCycleHours
                    : (((signalBtTotalDays != null ? (double) signalBtTotalDays : 0.0) * 24.0) / signalBtTotalCycles);
            if (Math.abs(hrsVal - Math.round(hrsVal)) < 0.05) {
                return String.format(java.util.Locale.US, "%d %s", Math.round(hrsVal), Math.round(hrsVal) == 1 ? "hora" : "horas");
            }
            return String.format(java.util.Locale.US, "%.1f horas", hrsVal);
        }
    }

    public String getSignalBtTimeframeLabel() {
        String tf = (signalBtTimeframe != null) ? signalBtTimeframe.toLowerCase().trim() : (timeframe != null ? timeframe.toLowerCase().trim() : "1h");
        switch (tf) {
            case "1month": case "1m": return "1 Mes";
            case "1week": case "1w": return "1 Semana";
            case "1d": return "1 Día";
            case "4h": return "4 Horas";
            case "15min": case "15m": return "15 Min";
            case "30min": case "30m": return "30 Min";
            case "1h": default: return "1 Hora";
        }
    }
    public Double getSelectedAccountCapital() {
        if (selectedAccountId != null && userAccountsCombo != null) {
            for (UserAccountDto acc : userAccountsCombo) {
                if (acc.getIdCuenta() != null && acc.getIdCuenta().equals(selectedAccountId)) {
                    if (acc.getCapital() != null && acc.getCapital() > 0) {
                        return acc.getCapital();
                    }
                }
            }
        }
        if (signalBtCombinedMetrics != null && signalBtCombinedMetrics.getInitialCapital() != null && signalBtCombinedMetrics.getInitialCapital() > 0) {
            return signalBtCombinedMetrics.getInitialCapital();
        }
        return 300.0;
    }

    public String getFormattedSignalBtInitialCapital() {
        Double cap = getSelectedAccountCapital();
        return String.format(java.util.Locale.US, "%,.2f", cap != null ? cap : 0.0);
    }

    public String getSelectedAccountName() {
        if (selectedAccountId != null && userAccountsCombo != null) {
            for (UserAccountDto acc : userAccountsCombo) {
                if (acc.getIdCuenta() != null && acc.getIdCuenta().equals(selectedAccountId)) {
                    if (acc.getNombreCuenta() != null && !acc.getNombreCuenta().trim().isEmpty()) {
                        return acc.getNombreCuenta().trim();
                    }
                }
            }
        }
        return "Cuenta #" + (selectedAccountId != null ? selectedAccountId : "-");
    }

    public Double getSelectedAccountRealCapital() {
        if (selectedAccountId != null && userAccountsCombo != null) {
            for (UserAccountDto acc : userAccountsCombo) {
                if (acc.getIdCuenta() != null && acc.getIdCuenta().equals(selectedAccountId)) {
                    return acc.getCapital() != null ? acc.getCapital() : 0.0;
                }
            }
        }
        return 0.0;
    }

    public String getFormattedSelectedAccountCapital() {
        Double cap = getSelectedAccountRealCapital();
        return String.format(java.util.Locale.US, "%,.2f", cap != null ? cap : 0.0);
    }

    private double accountPctBlindaje = 30.0;
    private double bucketConsPct = 40.0, bucketConsUsed = 0.0, bucketConsMax = 0.0, bucketConsAvail = 0.0;
    private boolean bucketConsCanOperate = false;
    private double bucketModPct = 30.0, bucketModUsed = 0.0, bucketModMax = 0.0, bucketModAvail = 0.0;
    private boolean bucketModCanOperate = false;
    private double bucketAgrPct = 30.0, bucketAgrUsed = 0.0, bucketAgrMax = 0.0, bucketAgrAvail = 0.0;
    private boolean bucketAgrCanOperate = false;

    public String getBucketBadgeText(String bucket) {
        return "$" + getFormattedSelectedAccountCapital();
    }

    public String getBucketBadgeStyle(String bucket) {
        String b = bucket != null ? bucket.toUpperCase() : "MODERADO";
        double used = "CONSERVADOR".equals(b) ? bucketConsUsed : ("AGRESIVO".equals(b) ? bucketAgrUsed : bucketModUsed);
        double max = "CONSERVADOR".equals(b) ? bucketConsMax : ("AGRESIVO".equals(b) ? bucketAgrMax : bucketModMax);
        boolean ok = "CONSERVADOR".equals(b) ? bucketConsCanOperate : ("AGRESIVO".equals(b) ? bucketAgrCanOperate : bucketModCanOperate);
        if (!ok) {
            return "background: rgba(239, 68, 68, 0.14); color: #dc2626; border: 1px solid #f87171;";
        }
        double ratio = (max > 0.0) ? (used / max) : 1.0;
        if (ratio >= 0.80) {
            return "background: rgba(245, 158, 11, 0.16); color: #b45309; border: 1px solid #f59e0b;";
        }
        return "background: rgba(16, 185, 129, 0.14); color: #059669; border: 1px solid #10b981;";
    }

    public String getBucketBadgeTooltip(String bucket) {
        String b = bucket != null ? bucket.toUpperCase() : "MODERADO";
        String label = "CONSERVADOR".equals(b) ? "Conservador" : ("AGRESIVO".equals(b) ? "Agresivo" : "Moderado");
        double pct = "CONSERVADOR".equals(b) ? bucketConsPct : ("AGRESIVO".equals(b) ? bucketAgrPct : bucketModPct);
        double used = "CONSERVADOR".equals(b) ? bucketConsUsed : ("AGRESIVO".equals(b) ? bucketAgrUsed : bucketModUsed);
        double max = "CONSERVADOR".equals(b) ? bucketConsMax : ("AGRESIVO".equals(b) ? bucketAgrMax : bucketModMax);
        double avail = "CONSERVADOR".equals(b) ? bucketConsAvail : ("AGRESIVO".equals(b) ? bucketAgrAvail : bucketModAvail);
        double ind = accountRealMarginIndicator != null ? accountRealMarginIndicator : 0.0;
        double minM = accountRealMinMargin != null ? accountRealMinMargin : 200.0;
        String indStr = ind >= 9999.0 ? "∞" : String.format(java.util.Locale.US, "%.1f%%", ind);
        return String.format(java.util.Locale.US,
                "Rubro %s (%.0f%%) | Margen Disponible: $%,.2f | Usado: $%,.2f / Tope: $%,.2f | Blindaje: %.0f%% | Ind. Global: %s (Mín: %.0f%%)",
                label, pct, avail, used, max, accountPctBlindaje, indStr, minM);
    }

    public Double getSelectedAccountComision() {
        if (selectedAccountId != null && userAccountsCombo != null) {
            for (UserAccountDto acc : userAccountsCombo) {
                if (acc.getIdCuenta() != null && acc.getIdCuenta().equals(selectedAccountId)) {
                    if (acc.getComision() != null) {
                        return acc.getComision();
                    }
                }
            }
        }
        return 0.0;
    }

    public String getFormattedSelectedAccountComision() {
        Double comm = getSelectedAccountComision();
        return String.format(java.util.Locale.US, "%.1f%%", comm != null ? comm : 0.0);
    }

    public String getFormattedSignalBtAllocationPct() {
        if (signalBtCombinedMetrics != null && signalBtCombinedMetrics.getAllocationPct() != null) {
            return signalBtCombinedMetrics.getFormattedAllocationPct();
        }
        return "3";
    }

    public String getFormattedSignalBtFinalCapital() {
        SignalBacktestMetricsDto m = getActiveSignalBtMetrics();
        return (m != null && m.getFinalCapital() != null)
                ? String.format(java.util.Locale.US, "%,.2f", m.getFinalCapital())
                : "0.00";
    }

    public Double getSignalBtTotalReturn() {
        SignalBacktestMetricsDto m = getActiveSignalBtMetrics();
        return (m != null && m.getTotalReturnPct() != null)
                ? m.getTotalReturnPct()
                : 0.0;
    }

    public Double getSignalBtTotalPnl() {
        SignalBacktestMetricsDto m = getActiveSignalBtMetrics();
        return (m != null && m.getNetProfit() != null)
                ? m.getNetProfit()
                : 0.0;
    }

    public ActiveCycleSummaryDto getActiveCycleSummary() {
        if (allActiveCycles != null && !allActiveCycles.isEmpty()) {
            String pA = (selectedPair != null ? selectedPair.trim() : "");
            String pB = (selectedPair2 != null ? selectedPair2.trim() : "");
            String s1 = pA + " - " + pB;
            String s2 = pB + " - " + pA;
            for (ActiveCycleSummaryDto c : allActiveCycles) {
                if (c.getSetup() != null && (c.getSetup().equalsIgnoreCase(s1) || c.getSetup().equalsIgnoreCase(s2))) {
                    return c;
                }
                if ((c.getPairA() != null && c.getPairA().equalsIgnoreCase(pA) && c.getPairB() != null && c.getPairB().equalsIgnoreCase(pB))
                        || (c.getPairA() != null && c.getPairA().equalsIgnoreCase(pB) && c.getPairB() != null && c.getPairB().equalsIgnoreCase(pA))) {
                    return c;
                }
            }
        }
        ActiveCycleSummaryDto emptyDto = new ActiveCycleSummaryDto();
        emptyDto.setHasActiveCycle(false);
        return emptyDto;
    }

    public String getFormattedSignalBtTotalPnl() {
        Double netProfit = getSignalBtTotalPnl();
        return String.format(java.util.Locale.US, "%,.2f", netProfit != null ? netProfit : 0.0);
    }

    public String getFormattedSignalBtTotalCommission() {
        SignalBacktestMetricsDto m = getActiveSignalBtMetrics();
        return m != null ? m.getFormattedTotalCommission() : "0.00";
    }

    public SignalBacktestMetricsDto getActiveSignalBtMetrics() {
        if ("TRIANGLES".equals(this.signalBtStrategySelected)) {
            return this.signalBtTrianglesMetrics != null ? this.signalBtTrianglesMetrics : new SignalBacktestMetricsDto();
        }
        return this.signalBtCombinedMetrics != null ? this.signalBtCombinedMetrics : new SignalBacktestMetricsDto();
    }

    public Double getSignalBtAvgReturnPerCycle() {
        return getActiveSignalBtMetrics().getAvgReturnPerCycle();
    }

    public String getFormattedSignalBtAvgReturnPerCycle() {
        return getActiveSignalBtMetrics().getFormattedAvgReturnPerCycle();
    }

    public Double getSignalBtAvgPnlPerCycle() {
        return getActiveSignalBtMetrics().getAvgPnlPerCycle();
    }

    public String getFormattedSignalBtAvgPnlPerCycle() {
        return getActiveSignalBtMetrics().getFormattedAvgPnlPerCycle();
    }

    public Double getSignalBtAvgEntriesPerCycle() {
        return getActiveSignalBtMetrics().getAvgEntriesPerCycle();
    }

    public String getFormattedSignalBtAvgEntriesPerCycle() {
        return getActiveSignalBtMetrics().getFormattedAvgEntriesPerCycle();
    }

    public Double getSignalBtAvgCapitalRequired() {
        return getActiveSignalBtMetrics().getAvgCapitalRequiredPerCycle();
    }

    public String getFormattedSignalBtAvgCapitalRequired() {
        return getActiveSignalBtMetrics().getFormattedAvgCapitalRequiredPerCycle();
    }

    public Double getSignalBtAvgPeakMargin() {
        return getActiveSignalBtMetrics().getAvgPeakMarginPerCycle();
    }

    public String getFormattedSignalBtAvgPeakMargin() {
        return getActiveSignalBtMetrics().getFormattedAvgPeakMarginPerCycle();
    }

    public Double getSignalBtAvgAdverseFloat() {
        return getActiveSignalBtMetrics().getAvgAdverseFloatPerCycle();
    }

    public String getFormattedSignalBtAvgAdverseFloat() {
        return getActiveSignalBtMetrics().getFormattedAvgAdverseFloatPerCycle();
    }

    public Integer getSignalBtMarginCappedCycles() {
        return getActiveSignalBtMetrics().getMarginCappedCycles();
    }

    public Integer getSignalBtTotalStoppedEntries() {
        return getActiveSignalBtMetrics().getTotalStoppedEntries();
    }

    public String getFormattedSignalBtTotalBars() {
        return String.format(java.util.Locale.US, "%,d", signalBtTotalBars != null ? signalBtTotalBars : 0);
    }

    public String getFormattedSignalBtTotalDays() {
        return String.format(java.util.Locale.US, "%,d", signalBtTotalDays != null ? signalBtTotalDays : 0);
    }

    public String getFormattedSignalBtTotalCycles() {
        return String.format(java.util.Locale.US, "%,d", signalBtTotalCycles != null ? signalBtTotalCycles : 0);
    }

    public String getFormattedSignalBtMarginCappedCycles() {
        return String.format(java.util.Locale.US, "%,d", getSignalBtMarginCappedCycles() != null ? getSignalBtMarginCappedCycles() : 0);
    }

    public String getFormattedSignalBtTotalStoppedEntries() {
        return String.format(java.util.Locale.US, "%,d", getSignalBtTotalStoppedEntries() != null ? getSignalBtTotalStoppedEntries() : 0);
    }


    public void setSignalBtComparisonCurveJson(String signalBtComparisonCurveJson) { this.signalBtComparisonCurveJson = signalBtComparisonCurveJson; }
    public void setSignalBtHistoryJson(String signalBtHistoryJson) { this.signalBtHistoryJson = signalBtHistoryJson; }

    public static class UserAccountDto implements java.io.Serializable {
        private Integer idUsuarioCuenta;
        private Integer idUsuario;
        private Integer idCuenta;
        private String nombreCuenta;
        private String correo;
        private Double capital;
        private Boolean activo;
        private Double comision = 0.0;
        private Double indicadorMargen = 200.0;
        private Double riesgoPorOperacion = 1.0;

        public Double getRiesgoPorOperacion() { return riesgoPorOperacion != null && riesgoPorOperacion > 0 ? riesgoPorOperacion : 1.0; }
        public void setRiesgoPorOperacion(Double riesgoPorOperacion) { this.riesgoPorOperacion = riesgoPorOperacion; }

        public Double getComision() { return comision; }
        public void setComision(Double comision) { this.comision = comision; }

        public Double getIndicadorMargen() { return indicadorMargen != null ? indicadorMargen : 200.0; }
        public void setIndicadorMargen(Double indicadorMargen) { this.indicadorMargen = indicadorMargen; }

        public Integer getIdUsuarioCuenta() { return idUsuarioCuenta; }
        public void setIdUsuarioCuenta(Integer idUsuarioCuenta) { this.idUsuarioCuenta = idUsuarioCuenta; }
        public Integer getIdUsuario() { return idUsuario; }
        public void setIdUsuario(Integer idUsuario) { this.idUsuario = idUsuario; }
        public Integer getIdCuenta() { return idCuenta; }
        public void setIdCuenta(Integer idCuenta) { this.idCuenta = idCuenta; }
        public String getNombreCuenta() { return nombreCuenta; }
        public void setNombreCuenta(String nombreCuenta) { this.nombreCuenta = nombreCuenta; }
        public String getCorreo() { return correo; }
        public void setCorreo(String correo) { this.correo = correo; }
        public Double getCapital() { return capital; }
        public void setCapital(Double capital) { this.capital = capital; }
        public Boolean getActivo() { return activo; }
        public void setActivo(Boolean activo) { this.activo = activo; }
    }

    private List<UserAccountDto> userAccountsCombo = new ArrayList<>();

    // --- Campos y Métodos para Modal de Nueva Cuenta ---
    private String nuevaCuentaNombre = "";
    private String nuevaCuentaCorreo = "";
    private Boolean nuevaCuentaActivo = true;
    private Double nuevaCuentaCapital = 0.0;
    private Double nuevaCuentaGanancia = 15.0;
    private Double nuevaCuentaRiesgo = 3.0;
    private Double nuevaCuentaComision = 0.0;
    private Boolean nuevaCuentaConcentradora = false;
    private Double nuevaCuentaIndicadorMargen = 200.0;

    public Double getNuevaCuentaIndicadorMargen() { return nuevaCuentaIndicadorMargen != null ? nuevaCuentaIndicadorMargen : 200.0; }
    public void setNuevaCuentaIndicadorMargen(Double nuevaCuentaIndicadorMargen) { this.nuevaCuentaIndicadorMargen = nuevaCuentaIndicadorMargen; }

    private Double editarCuentaIndicadorMargen = 200.0;
    public Double getEditarCuentaIndicadorMargen() { return editarCuentaIndicadorMargen != null ? editarCuentaIndicadorMargen : 200.0; }
    public void setEditarCuentaIndicadorMargen(Double editarCuentaIndicadorMargen) { this.editarCuentaIndicadorMargen = editarCuentaIndicadorMargen; }

    public String getNuevaCuentaNombre() { return nuevaCuentaNombre; }
    public void setNuevaCuentaNombre(String nuevaCuentaNombre) { this.nuevaCuentaNombre = nuevaCuentaNombre; }
    public String getNuevaCuentaCorreo() { return nuevaCuentaCorreo; }
    public void setNuevaCuentaCorreo(String nuevaCuentaCorreo) { this.nuevaCuentaCorreo = nuevaCuentaCorreo; }
    public Boolean getNuevaCuentaActivo() { return nuevaCuentaActivo; }
    public void setNuevaCuentaActivo(Boolean nuevaCuentaActivo) { this.nuevaCuentaActivo = nuevaCuentaActivo; }
    public Double getNuevaCuentaCapital() { return nuevaCuentaCapital; }
    public void setNuevaCuentaCapital(Double nuevaCuentaCapital) { this.nuevaCuentaCapital = nuevaCuentaCapital; }
    public Double getNuevaCuentaGanancia() { return nuevaCuentaGanancia; }
    public void setNuevaCuentaGanancia(Double nuevaCuentaGanancia) { this.nuevaCuentaGanancia = nuevaCuentaGanancia; }
    public Double getNuevaCuentaRiesgo() { return nuevaCuentaRiesgo; }
    public void setNuevaCuentaRiesgo(Double nuevaCuentaRiesgo) { this.nuevaCuentaRiesgo = nuevaCuentaRiesgo; }
    public Double getNuevaCuentaComision() { return nuevaCuentaComision; }
    public void setNuevaCuentaComision(Double nuevaCuentaComision) { this.nuevaCuentaComision = nuevaCuentaComision; }
    public Boolean getNuevaCuentaConcentradora() { return nuevaCuentaConcentradora; }
    public void setNuevaCuentaConcentradora(Boolean nuevaCuentaConcentradora) { this.nuevaCuentaConcentradora = nuevaCuentaConcentradora; }

    private Double nuevaCuentaPctConservador = 40.0;
    private Double nuevaCuentaPctModerado = 30.0;
    private Double nuevaCuentaPctAgresivo = 30.0;
    private Double nuevaCuentaPctBlindaje = 30.0;
    private Double nuevaCuentaPorcentajePerdida = 1.5;
    private Integer nuevaCuentaUsuarioId = null;

    public Double getNuevaCuentaPctConservador() { return nuevaCuentaPctConservador; }
    public void setNuevaCuentaPctConservador(Double nuevaCuentaPctConservador) { this.nuevaCuentaPctConservador = nuevaCuentaPctConservador; }
    public Double getNuevaCuentaPctModerado() { return nuevaCuentaPctModerado; }
    public void setNuevaCuentaPctModerado(Double nuevaCuentaPctModerado) { this.nuevaCuentaPctModerado = nuevaCuentaPctModerado; }
    public Double getNuevaCuentaPctAgresivo() { return nuevaCuentaPctAgresivo; }
    public void setNuevaCuentaPctAgresivo(Double nuevaCuentaPctAgresivo) { this.nuevaCuentaPctAgresivo = nuevaCuentaPctAgresivo; }
    public Double getNuevaCuentaPctBlindaje() { return nuevaCuentaPctBlindaje; }
    public void setNuevaCuentaPctBlindaje(Double nuevaCuentaPctBlindaje) { this.nuevaCuentaPctBlindaje = nuevaCuentaPctBlindaje; }
    public Double getNuevaCuentaPorcentajePerdida() { return nuevaCuentaPorcentajePerdida; }
    public void setNuevaCuentaPorcentajePerdida(Double nuevaCuentaPorcentajePerdida) { this.nuevaCuentaPorcentajePerdida = nuevaCuentaPorcentajePerdida; }
    public Integer getNuevaCuentaUsuarioId() { return nuevaCuentaUsuarioId; }
    public void setNuevaCuentaUsuarioId(Integer nuevaCuentaUsuarioId) { this.nuevaCuentaUsuarioId = nuevaCuentaUsuarioId; }

    public void prepararNuevaCuenta() {
        this.nuevaCuentaNombre = "";
        this.nuevaCuentaCorreo = "";
        this.nuevaCuentaActivo = true;
        this.nuevaCuentaCapital = 300.0;
        this.nuevaCuentaGanancia = 15.0;
        this.nuevaCuentaRiesgo = 3.0;
        this.nuevaCuentaComision = 0.0;
        this.nuevaCuentaConcentradora = false;
        this.nuevaCuentaIndicadorMargen = 200.0;
        this.nuevaCuentaPctConservador = 40.0;
        this.nuevaCuentaPctModerado = 30.0;
        this.nuevaCuentaPctAgresivo = 30.0;
        this.nuevaCuentaPctBlindaje = 30.0;
        this.nuevaCuentaPorcentajePerdida = 1.5;
        this.nuevaCuentaUsuarioId = securityBean != null ? (securityBean.getSelectedUserId() != null ? securityBean.getSelectedUserId() : securityBean.getIdUsuario()) : 1;
    }

    public void guardarNuevaCuenta() {
        if (securityBean != null && securityBean.getIdRole() != null && securityBean.getIdRole() >= 3) {
            log.warn("⚠️ Intento de crear cuenta bloqueado: Perfil no autorizado (idRole >= 3).");
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_WARN,
                            "No Autorizado", "Tu perfil no tiene permisos para dar de alta cuentas."));
            return;
        }
        if (isReadOnly()) {
            log.warn("⚠️ Intento de crear cuenta bloqueado: Modo solo lectura para otro usuario.");
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_WARN,
                            "Modo Solo Lectura", "No puedes dar de alta cuentas para otro usuario."));
            return;
        }
        if (nuevaCuentaNombre == null || nuevaCuentaNombre.trim().isEmpty()) {
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_WARN,
                            "Dato Requerido", "El nombre de la cuenta es obligatorio."));
            return;
        }

        double c = nuevaCuentaPctConservador != null ? nuevaCuentaPctConservador : 0.0;
        double m = nuevaCuentaPctModerado != null ? nuevaCuentaPctModerado : 0.0;
        double a = nuevaCuentaPctAgresivo != null ? nuevaCuentaPctAgresivo : 0.0;
        double sum = Math.round((c + m + a) * 100.0) / 100.0;
        if (Math.abs(sum - 100.0) > 0.05) {
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_ERROR,
                            "Validación de Perfil", "La suma del perfil de inversionista debe ser exactamente 100% (Actual: " + sum + "%)."));
            return;
        }

        try {
            Integer userId = null;
            if (this.nuevaCuentaUsuarioId != null && securityBean != null && securityBean.isAdmin()) {
                userId = this.nuevaCuentaUsuarioId;
            } else if (securityBean != null) {
                userId = securityBean.getSelectedUserId() != null ? securityBean.getSelectedUserId() : securityBean.getIdUsuario();
            }
            if (userId == null) {
                userId = 1;
            }

            RestTemplate restTemplate = SHARED_REST_TEMPLATE;
            org.springframework.http.HttpHeaders headers = new org.springframework.http.HttpHeaders();
            headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);

            java.util.Map<String, Object> payload = new java.util.HashMap<>();
            payload.put("idUsuario", userId);
            payload.put("nombre", nuevaCuentaNombre.trim());
            payload.put("correo", nuevaCuentaCorreo != null && !nuevaCuentaCorreo.trim().isEmpty() ? nuevaCuentaCorreo.trim() : null);
            payload.put("activo", Boolean.TRUE.equals(nuevaCuentaActivo));
            payload.put("capital", 0.0); // Capital inicial siempre 0.0; se fondea con depósitos
            payload.put("ganancia", nuevaCuentaGanancia != null ? nuevaCuentaGanancia : 0.0);
            payload.put("riesgoPorOperacion", nuevaCuentaRiesgo != null ? nuevaCuentaRiesgo : 3.0);
            payload.put("comision", nuevaCuentaComision != null ? nuevaCuentaComision : 0.0);
            payload.put("concentradora", Boolean.TRUE.equals(nuevaCuentaConcentradora));
            payload.put("indicadorMargen", nuevaCuentaIndicadorMargen != null ? nuevaCuentaIndicadorMargen : 200.0);
            payload.put("pctConservador", c);
            payload.put("pctModerado", m);
            payload.put("pctAgresivo", a);
            payload.put("pctBlindaje", nuevaCuentaPctBlindaje != null ? nuevaCuentaPctBlindaje : 30.0);
            payload.put("porcentajePerdida", nuevaCuentaPorcentajePerdida != null ? nuevaCuentaPorcentajePerdida : 1.5);
            if (this.editarCuentaUsuarioId != null && securityBean != null && securityBean.isAdmin()) {
                payload.put("idUsuario", this.editarCuentaUsuarioId);
            }

            org.springframework.http.HttpEntity<java.util.Map<String, Object>> requestEntity = new org.springframework.http.HttpEntity<>(payload, headers);

            String url = backendUrl + "/api/v1/cuentas/crear";
            log.info("Creando nueva cuenta para idUsuario {}: Nombre={}, Capital={}, Ganancia={}, Riesgo={}",
                    userId, nuevaCuentaNombre, nuevaCuentaCapital, nuevaCuentaGanancia, nuevaCuentaRiesgo);

            org.springframework.http.ResponseEntity<String> response = restTemplate.postForEntity(url, requestEntity, String.class);

            if (response.getStatusCode().is2xxSuccessful()) {
                ObjectMapper mapper = SHARED_MAPPER;
                JsonNode root = mapper.readTree(response.getBody());
                int createdId = root.has("idCuenta") ? root.get("idCuenta").asInt() : -1;

                // Recargar combo de cuentas y seleccionar la recién creada
                loadUserAccounts();
                if (createdId > 0) {
                    this.selectedAccountId = createdId;
                }
                loadUserRatiosList();
                loadAllActiveCycles();

                org.primefaces.PrimeFaces.current().executeScript("PF('nuevaCuentaDlg').hide();");

                javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                        new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_INFO,
                                "Cuenta Creada Exitosamente",
                                "Se registró la cuenta '" + nuevaCuentaNombre + "' asociada al usuario."));
            } else {
                javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                        new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_ERROR,
                                "Error al Crear", "No se pudo registrar la cuenta en el backend."));
            }
        } catch (Exception e) {
            log.error("Excepción al crear nueva cuenta: {}", e.getMessage(), e);
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_ERROR,
                            "Error", "Fallo al comunicar con el servidor: " + e.getMessage()));
        }
    }

    // --- Campos y Métodos para Modal de Edición de Cuenta ---
    private Integer editarCuentaId;
    private String editarCuentaNombre = "";
    private String editarCuentaCorreo = "";
    private Boolean editarCuentaActivo = true;
    private Double editarCuentaCapital = 300.0;
    private Double editarCuentaGanancia = 15.0;
    private Double editarCuentaRiesgo = 3.0;
    private Double editarCuentaComision = 0.0;
    private Boolean editarCuentaConcentradora = false;

    public Integer getEditarCuentaId() { return editarCuentaId; }
    public void setEditarCuentaId(Integer editarCuentaId) { this.editarCuentaId = editarCuentaId; }
    public String getEditarCuentaNombre() { return editarCuentaNombre; }
    public void setEditarCuentaNombre(String editarCuentaNombre) { this.editarCuentaNombre = editarCuentaNombre; }
    public String getEditarCuentaCorreo() { return editarCuentaCorreo; }
    public void setEditarCuentaCorreo(String editarCuentaCorreo) { this.editarCuentaCorreo = editarCuentaCorreo; }
    public Boolean getEditarCuentaActivo() { return editarCuentaActivo; }
    public void setEditarCuentaActivo(Boolean editarCuentaActivo) { this.editarCuentaActivo = editarCuentaActivo; }
    public Double getEditarCuentaCapital() { return editarCuentaCapital; }
    public void setEditarCuentaCapital(Double editarCuentaCapital) { this.editarCuentaCapital = editarCuentaCapital; }
    public Double getEditarCuentaGanancia() { return editarCuentaGanancia; }
    public void setEditarCuentaGanancia(Double editarCuentaGanancia) { this.editarCuentaGanancia = editarCuentaGanancia; }
    public Double getEditarCuentaRiesgo() { return editarCuentaRiesgo; }
    public void setEditarCuentaRiesgo(Double editarCuentaRiesgo) { this.editarCuentaRiesgo = editarCuentaRiesgo; }
    public Double getEditarCuentaComision() { return editarCuentaComision; }
    public void setEditarCuentaComision(Double editarCuentaComision) { this.editarCuentaComision = editarCuentaComision; }
    private Double editarCuentaPctConservador = 40.0;
    private Double editarCuentaPctModerado = 30.0;
    private Double editarCuentaPctAgresivo = 30.0;
    private Double editarCuentaPctBlindaje = 30.0;
    private Double editarCuentaPorcentajePerdida = 1.5;
    private Integer editarCuentaUsuarioId = null;

    public Double getEditarCuentaPctConservador() { return editarCuentaPctConservador; }
    public void setEditarCuentaPctConservador(Double editarCuentaPctConservador) { this.editarCuentaPctConservador = editarCuentaPctConservador; }
    public Double getEditarCuentaPctModerado() { return editarCuentaPctModerado; }
    public void setEditarCuentaPctModerado(Double editarCuentaPctModerado) { this.editarCuentaPctModerado = editarCuentaPctModerado; }
    public Double getEditarCuentaPctAgresivo() { return editarCuentaPctAgresivo; }
    public void setEditarCuentaPctAgresivo(Double editarCuentaPctAgresivo) { this.editarCuentaPctAgresivo = editarCuentaPctAgresivo; }
    public Double getEditarCuentaPctBlindaje() { return editarCuentaPctBlindaje; }
    public void setEditarCuentaPctBlindaje(Double editarCuentaPctBlindaje) { this.editarCuentaPctBlindaje = editarCuentaPctBlindaje; }
    public Double getEditarCuentaPorcentajePerdida() { return editarCuentaPorcentajePerdida; }
    public void setEditarCuentaPorcentajePerdida(Double editarCuentaPorcentajePerdida) { this.editarCuentaPorcentajePerdida = editarCuentaPorcentajePerdida; }
    public Integer getEditarCuentaUsuarioId() { return editarCuentaUsuarioId; }
    public void setEditarCuentaUsuarioId(Integer editarCuentaUsuarioId) { this.editarCuentaUsuarioId = editarCuentaUsuarioId; }
    public boolean isConcentradoraDisabledForEdit() {
        if (Boolean.TRUE.equals(editarCuentaConcentradora)) {
            return false;
        }
        return hasConcentradoraAccount(editarCuentaId != null ? editarCuentaId : selectedAccountId);
    }

    public boolean isConcentradoraDisabledForNew() {
        return hasConcentradoraAccount(null);
    }

    private static final java.util.concurrent.ConcurrentHashMap<String, Boolean> cachedHasConcentradora = new java.util.concurrent.ConcurrentHashMap<>();
    private static final java.util.concurrent.ConcurrentHashMap<String, Long> cachedHasConcentradoraTs = new java.util.concurrent.ConcurrentHashMap<>();

    public boolean hasConcentradoraAccount(Integer excludeAccountId) {
        String key = excludeAccountId != null ? String.valueOf(excludeAccountId) : "ALL";
        Long ts = cachedHasConcentradoraTs.get(key);
        if (ts != null && (System.currentTimeMillis() - ts) < 30_000L && cachedHasConcentradora.containsKey(key)) {
            return Boolean.TRUE.equals(cachedHasConcentradora.get(key));
        }
        try {
            RestTemplate restTemplate = SHARED_REST_TEMPLATE;
            String url = backendUrl + "/api/v1/cuentas/has-concentradora" + (excludeAccountId != null ? "?excludeId=" + excludeAccountId : "");
            String resp = restTemplate.getForObject(url, String.class);
            if (resp != null) {
                ObjectMapper mapper = SHARED_MAPPER;
                JsonNode root = mapper.readTree(resp);
                boolean val = root.has("hasConcentradora") && root.get("hasConcentradora").asBoolean();
                cachedHasConcentradora.put(key, val);
                cachedHasConcentradoraTs.put(key, System.currentTimeMillis());
                return val;
            }
        } catch (Exception e) {
            log.error("Error al consultar si existe cuenta concentradora: {}", e.getMessage());
        }
        return false;
    }

    public Boolean getEditarCuentaConcentradora() { return editarCuentaConcentradora; }
    public void setEditarCuentaConcentradora(Boolean editarCuentaConcentradora) { this.editarCuentaConcentradora = editarCuentaConcentradora; }

    public void prepararEditarCuentaId(Integer idCuenta) {
        if (idCuenta != null) {
            this.selectedAccountId = idCuenta;
        }
        prepararEditarCuenta();
    }

    public void prepararEditarCuenta() {
        if (isReadOnly()) {
            log.warn("⚠️ Intento de editar cuenta bloqueado: Modo solo lectura para otro usuario.");
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_WARN,
                            "Modo Solo Lectura", "No puedes editar cuentas de otro usuario."));
            return;
        }
        if (selectedAccountId == null) {
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_WARN,
                            "Sin Cuenta", "Seleccione una cuenta para editar."));
            return;
        }
        try {
            RestTemplate restTemplate = SHARED_REST_TEMPLATE;
            String url = backendUrl + "/api/v1/cuentas/" + selectedAccountId;
            String resp = restTemplate.getForObject(url, String.class);
            if (resp != null) {
                ObjectMapper mapper = SHARED_MAPPER;
                JsonNode root = mapper.readTree(resp);
                this.editarCuentaId = selectedAccountId;
                this.editarCuentaNombre = root.has("nombre") ? root.get("nombre").asText() : "";
                this.editarCuentaCorreo = root.has("correo") && !root.get("correo").isNull() ? root.get("correo").asText() : "";
                this.editarCuentaCapital = root.has("capital") ? root.get("capital").asDouble() : 0.0;
                this.editarCuentaActivo = root.has("activo") ? root.get("activo").asBoolean() : true;
                this.editarCuentaGanancia = root.has("ganancia") ? root.get("ganancia").asDouble() : 15.0;
                this.editarCuentaRiesgo = root.has("riesgoPorOperacion") ? root.get("riesgoPorOperacion").asDouble() : 3.0;
                this.editarCuentaComision = root.has("comision") ? root.get("comision").asDouble() : 0.0;
                this.editarCuentaConcentradora = root.has("concentradora") ? root.get("concentradora").asBoolean() : false;
                this.editarCuentaIndicadorMargen = root.has("indicadorMargen") ? root.get("indicadorMargen").asDouble() : 200.0;
                this.editarCuentaPctConservador = root.has("pctConservador") ? root.get("pctConservador").asDouble() : 40.0;
                this.editarCuentaPctModerado = root.has("pctModerado") ? root.get("pctModerado").asDouble() : 30.0;
                this.editarCuentaPctAgresivo = root.has("pctAgresivo") ? root.get("pctAgresivo").asDouble() : 30.0;
                this.editarCuentaPctBlindaje = root.has("pctBlindaje") && !root.get("pctBlindaje").isNull() ? root.get("pctBlindaje").asDouble() : 30.0;
                this.editarCuentaPorcentajePerdida = root.has("porcentajePerdida") && !root.get("porcentajePerdida").isNull() ? root.get("porcentajePerdida").asDouble() : 1.5;
                this.editarCuentaUsuarioId = root.has("idUsuario") && !root.get("idUsuario").isNull() ? root.get("idUsuario").asInt() : null;

                org.primefaces.PrimeFaces.current().executeScript("PF('editarCuentaDlg').show();");
            }
        } catch (Exception e) {
            log.error("Error al consultar detalles de cuenta para editar: {}", e.getMessage(), e);
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_ERROR,
                            "Error", "No se pudo cargar la información de la cuenta."));
        }
    }

    public void guardarEditarCuenta() {
        if (isReadOnly()) {
            log.warn("⚠️ Intento de guardar edición de cuenta bloqueado: Modo solo lectura.");
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_WARN,
                            "Modo Solo Lectura", "No puedes editar cuentas de otro usuario."));
            return;
        }
        if (editarCuentaNombre == null || editarCuentaNombre.trim().isEmpty()) {
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_WARN,
                            "Dato Requerido", "El nombre de la cuenta no puede estar vacío."));
            return;
        }

        double c = editarCuentaPctConservador != null ? editarCuentaPctConservador : 0.0;
        double m = editarCuentaPctModerado != null ? editarCuentaPctModerado : 0.0;
        double a = editarCuentaPctAgresivo != null ? editarCuentaPctAgresivo : 0.0;
        double sum = Math.round((c + m + a) * 100.0) / 100.0;
        if (Math.abs(sum - 100.0) > 0.05) {
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_ERROR,
                            "Validación de Perfil", "La suma del perfil de inversionista debe ser exactamente 100% (Actual: " + sum + "%)."));
            return;
        }

        try {
            RestTemplate restTemplate = SHARED_REST_TEMPLATE;
            org.springframework.http.HttpHeaders headers = new org.springframework.http.HttpHeaders();
            headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);

            java.util.Map<String, Object> payload = new java.util.HashMap<>();
            payload.put("idCuenta", editarCuentaId != null ? editarCuentaId : selectedAccountId);
            payload.put("nombre", editarCuentaNombre.trim());
            payload.put("correo", editarCuentaCorreo != null && !editarCuentaCorreo.trim().isEmpty() ? editarCuentaCorreo.trim() : null);
            payload.put("activo", Boolean.TRUE.equals(editarCuentaActivo));
            // El capital no es editable desde pantalla; se actualiza exclusivamente con depósitos y retiros en Reportes
            payload.put("ganancia", editarCuentaGanancia != null ? editarCuentaGanancia : 0.0);
            payload.put("riesgoPorOperacion", editarCuentaRiesgo != null ? editarCuentaRiesgo : 3.0);
            payload.put("comision", editarCuentaComision != null ? editarCuentaComision : 0.0);
            payload.put("concentradora", Boolean.TRUE.equals(editarCuentaConcentradora));
            payload.put("indicadorMargen", editarCuentaIndicadorMargen != null ? editarCuentaIndicadorMargen : 200.0);
            payload.put("pctConservador", c);
            payload.put("pctModerado", m);
            payload.put("pctAgresivo", a);
            payload.put("pctBlindaje", editarCuentaPctBlindaje != null ? editarCuentaPctBlindaje : 30.0);
            payload.put("porcentajePerdida", editarCuentaPorcentajePerdida != null ? editarCuentaPorcentajePerdida : 1.5);
            if (this.editarCuentaUsuarioId != null && securityBean != null && securityBean.isAdmin()) {
                payload.put("idUsuario", this.editarCuentaUsuarioId);
            }

            org.springframework.http.HttpEntity<java.util.Map<String, Object>> requestEntity = new org.springframework.http.HttpEntity<>(payload, headers);

            String url = backendUrl + "/api/v1/cuentas/editar";
            log.info("Guardando edición de cuenta #{}: Nombre={}, Capital={}, Ganancia={}, Riesgo={}, Activo={}",
                    editarCuentaId, editarCuentaNombre, editarCuentaCapital, editarCuentaGanancia, editarCuentaRiesgo, editarCuentaActivo);

            org.springframework.http.ResponseEntity<String> response = restTemplate.postForEntity(url, requestEntity, String.class);

            if (response.getStatusCode().is2xxSuccessful()) {
                loadUserAccounts();
                loadUserRatiosList();
                loadAllActiveCycles();
                onCuentaChange();

                org.primefaces.PrimeFaces.current().executeScript("PF('editarCuentaDlg').hide();");

                javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                        new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_INFO,
                                "Cuenta Actualizada",
                                "Se actualizaron exitosamente los valores de la cuenta '" + editarCuentaNombre + "'."));
            } else {
                javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                        new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_ERROR,
                                "Error al Guardar", "No se pudo actualizar la cuenta en el backend."));
            }
        } catch (Exception e) {
            log.error("Excepción al guardar edición de cuenta: {}", e.getMessage(), e);
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_ERROR,
                            "Error", "Fallo al comunicar con el servidor: " + e.getMessage()));
        }
    }

    // =========================================================================
    // DTO Y METODOS PARA COPIAR PARAMETRIZACIONES ENTRE CUENTAS
    // =========================================================================
    public static class UsuarioOrigenDto implements java.io.Serializable {
        private static final long serialVersionUID = 1L;
        private Integer idUsuario;
        private String nombre;
        private String username;

        public UsuarioOrigenDto() {}

        public UsuarioOrigenDto(Integer idUsuario, String nombre, String username) {
            this.idUsuario = idUsuario;
            this.nombre = nombre;
            this.username = username;
        }

        public Integer getIdUsuario() { return idUsuario; }
        public void setIdUsuario(Integer idUsuario) { this.idUsuario = idUsuario; }

        public String getNombre() { return nombre; }
        public void setNombre(String nombre) { this.nombre = nombre; }

        public String getUsername() { return username; }
        public void setUsername(String username) { this.username = username; }
    }

    public static class CuentaOrigenDto implements java.io.Serializable {
        private static final long serialVersionUID = 1L;
        private Integer idCuenta;
        private String nombreCuenta;
        private String nombreUsuario;
        private String label;

        public CuentaOrigenDto() {}

        public CuentaOrigenDto(Integer idCuenta, String nombreCuenta, String nombreUsuario, String label) {
            this.idCuenta = idCuenta;
            this.nombreCuenta = nombreCuenta;
            this.nombreUsuario = nombreUsuario;
            this.label = label;
        }

        public Integer getIdCuenta() { return idCuenta; }
        public void setIdCuenta(Integer idCuenta) { this.idCuenta = idCuenta; }

        public String getNombreCuenta() { return nombreCuenta; }
        public void setNombreCuenta(String nombreCuenta) { this.nombreCuenta = nombreCuenta; }

        public String getNombreUsuario() { return nombreUsuario; }
        public void setNombreUsuario(String nombreUsuario) { this.nombreUsuario = nombreUsuario; }

        public String getLabel() { return label; }
        public void setLabel(String label) { this.label = label; }
    }

    private List<UsuarioOrigenDto> usuariosOrigenCombo = new ArrayList<>();
    private Integer selectedUsuarioOrigenId;
    private List<CuentaOrigenDto> cuentasOrigenCombo = new ArrayList<>();
    private Integer selectedCuentaOrigenId;
    private DualListModel<String> pickListEstrategia = new DualListModel<>(new ArrayList<>(), new ArrayList<>());
    private List<String> initialSourceItems = new ArrayList<>();
    private String estrategiaACopiar = "RATIOS";

    public List<UsuarioOrigenDto> getUsuariosOrigenCombo() { return usuariosOrigenCombo; }
    public void setUsuariosOrigenCombo(List<UsuarioOrigenDto> usuariosOrigenCombo) { this.usuariosOrigenCombo = usuariosOrigenCombo; }

    public Integer getSelectedUsuarioOrigenId() { return selectedUsuarioOrigenId; }
    public void setSelectedUsuarioOrigenId(Integer selectedUsuarioOrigenId) { this.selectedUsuarioOrigenId = selectedUsuarioOrigenId; }

    public List<CuentaOrigenDto> getCuentasOrigenCombo() { return cuentasOrigenCombo; }
    public void setCuentasOrigenCombo(List<CuentaOrigenDto> cuentasOrigenCombo) { this.cuentasOrigenCombo = cuentasOrigenCombo; }

    public Integer getSelectedCuentaOrigenId() { return selectedCuentaOrigenId; }
    public void setSelectedCuentaOrigenId(Integer selectedCuentaOrigenId) { this.selectedCuentaOrigenId = selectedCuentaOrigenId; }

    public DualListModel<String> getPickListEstrategia() {
        if (pickListEstrategia == null) {
            pickListEstrategia = new DualListModel<>(new ArrayList<>(), new ArrayList<>());
        }
        return pickListEstrategia;
    }
    public void setPickListEstrategia(DualListModel<String> pickListEstrategia) { this.pickListEstrategia = pickListEstrategia; }

    public String getEstrategiaACopiar() { return estrategiaACopiar; }
    public void setEstrategiaACopiar(String estrategiaACopiar) { this.estrategiaACopiar = estrategiaACopiar; }

    public void abrirDialogoCopiarEstrategia(String estrategia) {
        if (estrategia != null && !estrategia.trim().isEmpty()) {
            this.estrategiaACopiar = estrategia.trim().toUpperCase();
        } else {
            this.estrategiaACopiar = this.activeStrategy != null ? this.activeStrategy : "RATIOS";
        }
        log.info("Abriendo diálogo para copiar parametrizaciones de estrategia: {}", this.estrategiaACopiar);
        cargarUsuariosOrigen();

        Integer currentUid = getEffectiveUserId();
        boolean userFound = false;
        if (this.usuariosOrigenCombo != null) {
            for (UsuarioOrigenDto u : this.usuariosOrigenCombo) {
                if (u.getIdUsuario() != null && u.getIdUsuario().equals(currentUid)) {
                    this.selectedUsuarioOrigenId = u.getIdUsuario();
                    userFound = true;
                    break;
                }
            }
        }
        if (!userFound && this.usuariosOrigenCombo != null && !this.usuariosOrigenCombo.isEmpty()) {
            this.selectedUsuarioOrigenId = this.usuariosOrigenCombo.get(0).getIdUsuario();
        }

        onUsuarioOrigenChange();
    }

    private Integer getEffectiveUserId() {
        Integer uid = null;
        if (securityBean != null) {
            uid = securityBean.getSelectedUserId() != null ? securityBean.getSelectedUserId() : securityBean.getIdUsuario();
        }
        return uid != null ? uid : 1;
    }

    public void cargarUsuariosOrigen() {
        try {
            RestTemplate restTemplate = SHARED_REST_TEMPLATE;
            ObjectMapper mapper = SHARED_MAPPER;
            String url = backendUrl + "/api/v1/estrategias/usuarios-origen";
            String responseStr = restTemplate.getForObject(url, String.class);
            List<UsuarioOrigenDto> list = new ArrayList<>();
            if (responseStr != null && !responseStr.isEmpty()) {
                JsonNode rootNode = mapper.readTree(responseStr);
                if (rootNode.isArray()) {
                    for (JsonNode item : rootNode) {
                        UsuarioOrigenDto dto = new UsuarioOrigenDto();
                        if (item.has("idUsuario")) dto.setIdUsuario(item.get("idUsuario").asInt());
                        if (item.has("nombre")) dto.setNombre(item.get("nombre").asText());
                        if (item.has("username")) dto.setUsername(item.get("username").asText());
                        list.add(dto);
                    }
                }
            }
            this.usuariosOrigenCombo = list;
            log.info("Usuarios origen cargados para copia: {}", list.size());
        } catch (Exception e) {
            log.error("Error al cargar usuarios origen para copiar parametrizaciones: {}", e.getMessage(), e);
            this.usuariosOrigenCombo = new ArrayList<>();
        }
    }

    public void onUsuarioOrigenChange() {
        log.info("Usuario origen cambiado a: {}", this.selectedUsuarioOrigenId);
        cargarCuentasUsuarioOrigen();
        if (this.cuentasOrigenCombo != null && !this.cuentasOrigenCombo.isEmpty()) {
            this.selectedCuentaOrigenId = this.cuentasOrigenCombo.get(0).getIdCuenta();
        } else {
            this.selectedCuentaOrigenId = null;
        }
        cargarPickListEstrategia();
    }

    public void cargarCuentasUsuarioOrigen() {
        try {
            if (this.selectedUsuarioOrigenId == null) {
                this.cuentasOrigenCombo = new ArrayList<>();
                return;
            }
            RestTemplate restTemplate = SHARED_REST_TEMPLATE;
            ObjectMapper mapper = SHARED_MAPPER;
            String url = backendUrl + "/api/v1/estrategias/cuentas-usuario/" + this.selectedUsuarioOrigenId;
            if (this.selectedAccountId != null) {
                url += "?excludeAccountId=" + this.selectedAccountId;
            }
            String responseStr = restTemplate.getForObject(url, String.class);
            List<CuentaOrigenDto> list = new ArrayList<>();
            if (responseStr != null && !responseStr.isEmpty()) {
                JsonNode rootNode = mapper.readTree(responseStr);
                if (rootNode.isArray()) {
                    for (JsonNode item : rootNode) {
                        CuentaOrigenDto dto = new CuentaOrigenDto();
                        if (item.has("idCuenta")) dto.setIdCuenta(item.get("idCuenta").asInt());
                        if (item.has("nombreCuenta")) dto.setNombreCuenta(item.get("nombreCuenta").asText());
                        if (item.has("label")) dto.setLabel(item.get("label").asText());
                        list.add(dto);
                    }
                }
            }
            this.cuentasOrigenCombo = list;
            log.info("Cuentas del usuario {} cargadas: {}", this.selectedUsuarioOrigenId, list.size());
        } catch (Exception e) {
            log.error("Error al cargar cuentas del usuario {}: {}", this.selectedUsuarioOrigenId, e.getMessage(), e);
            this.cuentasOrigenCombo = new ArrayList<>();
        }
    }

    public void onCuentaOrigenChange() {
        log.info("Cuenta origen seleccionada cambió a: {}", this.selectedCuentaOrigenId);
        cargarPickListEstrategia();
    }

    public void cargarPickListEstrategia() {
        try {
            RestTemplate restTemplate = SHARED_REST_TEMPLATE;
            ObjectMapper mapper = SHARED_MAPPER;
            String strat = this.estrategiaACopiar != null ? this.estrategiaACopiar : "RATIOS";

            // 1. Cargar items de la cuenta DESTINO (para que aparezcan los que ya tiene)
            List<String> targetList = new ArrayList<>();
            if (this.selectedAccountId != null) {
                String destUrl = backendUrl + "/api/v1/estrategias/items-cuenta/" + strat + "/" + this.selectedAccountId;
                try {
                    String destResp = restTemplate.getForObject(destUrl, String.class);
                    if (destResp != null && !destResp.isEmpty()) {
                        JsonNode destNode = mapper.readTree(destResp);
                        if (destNode.isArray()) {
                            for (JsonNode item : destNode) {
                                targetList.add(item.asText());
                            }
                        }
                    }
                } catch (Exception exDest) {
                    log.error("Error al cargar items de cuenta destino #{}: {}", this.selectedAccountId, exDest.getMessage());
                }
            }

            // 2. Cargar items de la cuenta ORIGEN
            List<String> sourceList = new ArrayList<>();
            if (this.selectedCuentaOrigenId != null) {
                String srcUrl = backendUrl + "/api/v1/estrategias/items-cuenta/" + strat + "/" + this.selectedCuentaOrigenId;
                try {
                    String srcResp = restTemplate.getForObject(srcUrl, String.class);
                    if (srcResp != null && !srcResp.isEmpty()) {
                        JsonNode srcNode = mapper.readTree(srcResp);
                        if (srcNode.isArray()) {
                            for (JsonNode item : srcNode) {
                                sourceList.add(item.asText());
                            }
                        }
                    }
                } catch (Exception exSrc) {
                    log.error("Error al cargar items de cuenta origen #{}: {}", this.selectedCuentaOrigenId, exSrc.getMessage());
                }
            }

            this.initialSourceItems = new ArrayList<>(sourceList);
            this.initialTargetItems = new ArrayList<>(targetList);
            this.transferredToTarget = new ArrayList<>();
            this.pickListEstrategia = new DualListModel<>(sourceList, targetList);
            log.info("PickList cargado: Origen ({})={}, Destino ({})={}",
                    this.selectedCuentaOrigenId, sourceList.size(), this.selectedAccountId, targetList.size());
        } catch (Exception e) {
            log.error("Error al construir picklist para estrategia: {}", e.getMessage(), e);
            this.initialSourceItems = new ArrayList<>();
            this.initialTargetItems = new ArrayList<>();
            this.transferredToTarget = new ArrayList<>();
            this.pickListEstrategia = new DualListModel<>(new ArrayList<>(), new ArrayList<>());
        }
    }

    private List<String> initialTargetItems = new ArrayList<>();
    private List<String> transferredToTarget = new ArrayList<>();

    public void onPickListTransfer(org.primefaces.event.TransferEvent event) {
        if (event == null || event.getItems() == null) return;
        for (Object obj : event.getItems()) {
            if (obj == null) continue;
            String val = String.valueOf(obj);
            if (event.isAdd()) {
                if (!this.transferredToTarget.contains(val)) {
                    this.transferredToTarget.add(val);
                }
            } else if (event.isRemove()) {
                this.transferredToTarget.remove(val);
            }
        }
        log.info("PickList transfer ({}): items={}, acumuladosParaCopiar={}",
                event.isAdd() ? "ADD" : "REMOVE", event.getItems(), this.transferredToTarget);
    }

    public void ejecutarCopiaParametrizaciones() {
        try {
            if (this.selectedCuentaOrigenId == null) {
                javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                        new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_WARN,
                                "Cuenta Origen No Seleccionada",
                                "Por favor selecciona una cuenta origen."));
                return;
            }
            if (this.selectedAccountId == null) {
                javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                        new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_WARN,
                                "Cuenta Destino No Seleccionada",
                                "No se ha detectado una cuenta destino activa."));
                return;
            }

            // Determinar ÚNICAMENTE los items trasladados explícitamente desde Origen hacia Destino.
            // (Nunca usar initialSource - currentSource: si currentSource llegara vacío, copiaría toda la lista.)
            List<String> itemsACopiar = new ArrayList<>();
            if (this.transferredToTarget != null && !this.transferredToTarget.isEmpty()) {
                itemsACopiar.addAll(this.transferredToTarget);
            } else {
                List<String> currentTarget = (this.pickListEstrategia != null && this.pickListEstrategia.getTarget() != null)
                        ? this.pickListEstrategia.getTarget() : new ArrayList<>();
                for (String item : currentTarget) {
                    if (!this.initialTargetItems.contains(item) && !itemsACopiar.contains(item)) {
                        itemsACopiar.add(item);
                    }
                }
            }

            if (itemsACopiar.isEmpty()) {
                javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                        new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_WARN,
                                "Sin Elementos Seleccionados",
                                "Por favor traslada al menos un par desde Origen hacia la derecha (Destino) para copiar sus parametrizaciones."));
                return;
            }

            RestTemplate restTemplate = SHARED_REST_TEMPLATE;
            org.springframework.http.HttpHeaders headers = new org.springframework.http.HttpHeaders();
            headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);

            Map<String, Object> payload = new HashMap<>();
            payload.put("idCuentaOrigen", this.selectedCuentaOrigenId);
            payload.put("idCuentaDestino", this.selectedAccountId);
            payload.put("idUsuarioDestino", getEffectiveUserId());
            payload.put("estrategia", this.estrategiaACopiar != null ? this.estrategiaACopiar : "RATIOS");
            payload.put("items", itemsACopiar);

            org.springframework.http.HttpEntity<Map<String, Object>> requestEntity = new org.springframework.http.HttpEntity<>(payload, headers);
            String url = backendUrl + "/api/v1/estrategias/copiar-parametrizaciones";
            org.springframework.http.ResponseEntity<String> response = restTemplate.postForEntity(url, requestEntity, String.class);

            if (response.getStatusCode().is2xxSuccessful()) {
                String strat = this.estrategiaACopiar != null ? this.estrategiaACopiar.toUpperCase() : "RATIOS";
                if ("RATIOS".equals(strat) || "RATIO".equals(strat)) {
                    loadUserRatiosList();
                } else if ("CART".equals(strat) || "RIDER".equals(strat)) {
                    loadUserCartList();
                } else if ("SNIPER".equals(strat)) {
                    loadUserSniperList();
                } else if ("BREAKOUT".equals(strat) || "BREAKOUTNY".equals(strat)) {
                    loadUserBreakoutList();
                } else if ("SILVERBULLET".equals(strat) || "SILVER_BULLET".equals(strat)) {
                    loadUserSilverBulletList();
                } else if ("QTREND".equals(strat)) {
                    loadUserQTrendList();
                } else if ("ICHIMOKU".equals(strat)) {
                    loadUserIchimokuList();
                } else if ("VWAP".equals(strat)) {
                    loadUserVwapList();
                } else if ("PATRON4H".equals(strat)) {
                    loadUserPatron4hList();
                } else if ("SPEEDBOT".equals(strat)) {
                    loadUserSpeedBotList();
                }

                org.primefaces.PrimeFaces.current().executeScript("PF('dlgCopiarEstrategia').hide();");
                if (org.primefaces.PrimeFaces.current() != null && org.primefaces.PrimeFaces.current().isAjaxRequest()) {
                    org.primefaces.PrimeFaces.current().ajax().update("aetherForm");
                }

                int copiedCount = 0;
                int omittedCount = 0;
                List<String> omittedList = new ArrayList<>();
                try {
                    if (response.getBody() != null) {
                        com.fasterxml.jackson.databind.ObjectMapper mapper = new com.fasterxml.jackson.databind.ObjectMapper();
                        com.fasterxml.jackson.databind.JsonNode respNode = mapper.readTree(response.getBody());
                        if (respNode.has("copiedCount")) {
                            copiedCount = respNode.get("copiedCount").asInt();
                        }
                        if (respNode.has("omittedCount")) {
                            omittedCount = respNode.get("omittedCount").asInt();
                        }
                        if (respNode.has("omittedItems") && respNode.get("omittedItems").isArray()) {
                            for (com.fasterxml.jackson.databind.JsonNode oItem : respNode.get("omittedItems")) {
                                omittedList.add(oItem.asText());
                            }
                        }
                    }
                } catch (Exception parseEx) {
                    log.warn("No se pudo parsear detalle de respuesta al copiar: {}", parseEx.getMessage());
                }

                if (omittedCount > 0 && copiedCount == 0) {
                    javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                            new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_WARN,
                                    "Copia No Realizada",
                                    "No se copiaron los elementos (" + String.join(", ", omittedList) + ") porque la cuenta destino tiene posiciones abiertas actualmente."));
                } else if (omittedCount > 0 && copiedCount > 0) {
                    javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                            new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_WARN,
                                    "Copia Parcial",
                                    "Se copiaron " + copiedCount + " parametrización(es). Se omitieron " + omittedCount + " (" + String.join(", ", omittedList) + ") debido a que la cuenta destino tiene posiciones abiertas."));
                } else {
                    javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                            new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_INFO,
                                    "Parametrizaciones Copiadas",
                                    "Se copiaron exitosamente " + copiedCount + " configuraciones a tu cuenta."));
                }
            } else {
                javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                        new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_ERROR,
                                "Error al Copiar", "El servidor retornó un código de error: " + response.getStatusCode()));
            }
        } catch (Exception e) {
            log.error("Excepción al ejecutar copia de parametrizaciones: {}", e.getMessage(), e);
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_ERROR,
                            "Error de Comunicación", "Fallo al comunicar con el backend: " + e.getMessage()));
        }
    }

    private Integer selectedAccountId;
    
    private String ratioToClose;
    public String getRatioToClose() { return ratioToClose; }
    public void setRatioToClose(String ratioToClose) { this.ratioToClose = ratioToClose; }

    private String tipoCierre = "Tolerante";
    public String getTipoCierre() {
        if (tipoCierre == null || "Diferencia".equalsIgnoreCase(tipoCierre) || "Tolerante".equalsIgnoreCase(tipoCierre)) {
            return "Tolerante";
        }
        if ("Divergencia".equalsIgnoreCase(tipoCierre) || "Reactivo".equalsIgnoreCase(tipoCierre)) {
            return "Reactivo";
        }
        return "Sincrono";
    }
    public void setTipoCierre(String tipoCierre) {
        if ("Diferencia".equalsIgnoreCase(tipoCierre) || "Tolerante".equalsIgnoreCase(tipoCierre)) {
            this.tipoCierre = "Tolerante";
        } else if ("Divergencia".equalsIgnoreCase(tipoCierre) || "Reactivo".equalsIgnoreCase(tipoCierre)) {
            this.tipoCierre = "Reactivo";
        } else {
            this.tipoCierre = "Sincrono";
        }
        this.cierreDivergencia = "Reactivo".equalsIgnoreCase(this.tipoCierre);
    }

    private Double umbralDiferencia = 0.2;
    public Double getUmbralDiferencia() { return umbralDiferencia != null ? umbralDiferencia : 0.2; }
    public void setUmbralDiferencia(Double umbralDiferencia) { this.umbralDiferencia = umbralDiferencia; }

    private Boolean cierreDivergencia = false;
    public Boolean getCierreDivergencia() { return "Reactivo".equalsIgnoreCase(this.tipoCierre) || "Divergencia".equalsIgnoreCase(this.tipoCierre); }
    public Boolean isCierreDivergencia() { return "Reactivo".equalsIgnoreCase(this.tipoCierre) || "Divergencia".equalsIgnoreCase(this.tipoCierre); }
    public void setCierreDivergencia(Boolean cierreDivergencia) {
        this.cierreDivergencia = cierreDivergencia;
        if (Boolean.TRUE.equals(cierreDivergencia)) {
            this.tipoCierre = "Reactivo";
        }
    }

    public void onTipoCierreChange() {
        log.info("▶ VR cambiado a: {} (Umbral: {})", this.tipoCierre, this.umbralDiferencia);
        if (this.ratioExistsInDb) {
            actualizarTipoCierre();
        }
    }

    public void actualizarTipoCierre() {
        try {
            if (this.selectedPair == null || this.selectedPair2 == null) return;

            Integer userId = null;
            if (securityBean != null) {
                userId = securityBean.getSelectedUserId() != null ? securityBean.getSelectedUserId() : securityBean.getIdUsuario();
            }
            if (userId == null) {
                userId = 1;
            }

            if (this.selectedAccountId == null && this.userAccountsCombo != null && !this.userAccountsCombo.isEmpty()) {
                this.selectedAccountId = this.userAccountsCombo.get(0).getIdCuenta();
            }

            RestTemplate restTemplate = SHARED_REST_TEMPLATE;
            org.springframework.http.HttpHeaders headers = new org.springframework.http.HttpHeaders();
            headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);

            java.util.Map<String, Object> payload = new java.util.HashMap<>();
            payload.put("idUsuario", userId);
            payload.put("idCuenta", this.selectedAccountId);
            payload.put("numerador", this.selectedPair);
            payload.put("denominador", this.selectedPair2);
            payload.put("tipoCierre", this.tipoCierre != null ? this.tipoCierre : "Tolerante");
            payload.put("umbralDiferencia", this.umbralDiferencia != null ? this.umbralDiferencia : 0.2);

            org.springframework.http.HttpEntity<java.util.Map<String, Object>> requestEntity = new org.springframework.http.HttpEntity<>(payload, headers);
            String url = backendUrl + "/api/v1/user-ratios/update-vr";
            org.springframework.http.ResponseEntity<String> response = restTemplate.postForEntity(url, requestEntity, String.class);
            if (response.getStatusCode().is2xxSuccessful()) {
                loadUserRatiosList();
                String umbralText = "Tolerante".equalsIgnoreCase(this.tipoCierre) ? (" (≤ " + this.umbralDiferencia + ")") : "";
                javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                        new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_INFO,
                                "Vector de Retorno (VR)", "Régimen de cierre actualizado a " + this.tipoCierre + umbralText + " para " + this.selectedPair + "/" + this.selectedPair2));
            }
        } catch (Exception e) {
            log.error("Error al actualizar tipoCierre (VR): {}", e.getMessage());
        }
    }

    private String accionCierre = "Continua";
    public String getAccionCierre() { return accionCierre != null ? accionCierre : "Continua"; }
    public void setAccionCierre(String accionCierre) { this.accionCierre = accionCierre; }

    public void onAccionCierreChange() {
        log.info("▶ Acción Post-Cierre cambiada a: {}", this.accionCierre);
        if (this.ratioExistsInDb) {
            guardarRatio();
        }
    }

    private Boolean salirBreakeven = false;
    public Boolean getSalirBreakeven() { return salirBreakeven != null ? salirBreakeven : false; }
    public Boolean isSalirBreakeven() { return salirBreakeven != null ? salirBreakeven : false; }
    public void setSalirBreakeven(Boolean salirBreakeven) { this.salirBreakeven = salirBreakeven; }

    public void onSalirBreakevenChange() {
        log.info("▶ Salir Breakeven cambiado a: {} para {}/{} (Cuenta: {})", this.salirBreakeven, this.selectedPair, this.selectedPair2, this.selectedAccountId);
        actualizarSalirBreakeven();
    }

    public void actualizarSalirBreakeven() {
        try {
            if (this.selectedPair == null || this.selectedPair2 == null) return;

            Integer userId = null;
            if (securityBean != null) {
                userId = securityBean.getSelectedUserId() != null ? securityBean.getSelectedUserId() : securityBean.getIdUsuario();
            }
            if (userId == null) {
                userId = 1;
            }

            if (this.selectedAccountId == null && this.userAccountsCombo != null && !this.userAccountsCombo.isEmpty()) {
                this.selectedAccountId = this.userAccountsCombo.get(0).getIdCuenta();
            }

            RestTemplate restTemplate = SHARED_REST_TEMPLATE;
            org.springframework.http.HttpHeaders headers = new org.springframework.http.HttpHeaders();
            headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);

            java.util.Map<String, Object> payload = new java.util.HashMap<>();
            payload.put("idUsuario", userId);
            payload.put("idCuenta", this.selectedAccountId);
            payload.put("numerador", this.selectedPair);
            payload.put("denominador", this.selectedPair2);
            payload.put("salirBreakeven", Boolean.TRUE.equals(this.salirBreakeven));

            org.springframework.http.HttpEntity<java.util.Map<String, Object>> requestEntity = new org.springframework.http.HttpEntity<>(payload, headers);
            String url = backendUrl + "/api/v1/user-ratios/update-breakeven";
            org.springframework.http.ResponseEntity<String> response = restTemplate.postForEntity(url, requestEntity, String.class);
            if (response.getStatusCode().is2xxSuccessful()) {
                loadUserRatiosList();
                String estado = Boolean.TRUE.equals(this.salirBreakeven) ? "Activada" : "Desactivada";
                javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                        new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_INFO,
                                "Break-Even", "Salida en Break-Even " + estado + " para " + this.selectedPair + "/" + this.selectedPair2));
            }
        } catch (Exception e) {
            log.error("Error al actualizar salirBreakeven: {}", e.getMessage());
        }
    }

    private Boolean ratioUsarTSL = true;
    public Boolean getRatioUsarTSL() { return ratioUsarTSL != null ? ratioUsarTSL : true; }
    public Boolean isRatioUsarTSL() { return ratioUsarTSL != null ? ratioUsarTSL : true; }
    public void setRatioUsarTSL(Boolean ratioUsarTSL) { this.ratioUsarTSL = ratioUsarTSL; }
    public Boolean getRatioUsarTsl() { return getRatioUsarTSL(); }
    public Boolean isRatioUsarTsl() { return isRatioUsarTSL(); }
    public void setRatioUsarTsl(Boolean ratioUsarTsl) { setRatioUsarTSL(ratioUsarTsl); }

    public void onRatioTslChange() {
        log.info("▶ Ratio Usar TSL cambiado a: {} para {}/{} (Cuenta: {})", this.ratioUsarTSL, this.selectedPair, this.selectedPair2, this.selectedAccountId);
        actualizarRatioTsl();
    }

    public void actualizarRatioTsl() {
        try {
            if (this.selectedPair == null || this.selectedPair2 == null) return;

            Integer userId = null;
            if (securityBean != null) {
                userId = securityBean.getSelectedUserId() != null ? securityBean.getSelectedUserId() : securityBean.getIdUsuario();
            }
            if (userId == null) {
                userId = 1;
            }

            if (this.selectedAccountId == null && this.userAccountsCombo != null && !this.userAccountsCombo.isEmpty()) {
                this.selectedAccountId = this.userAccountsCombo.get(0).getIdCuenta();
            }

            RestTemplate restTemplate = SHARED_REST_TEMPLATE;
            org.springframework.http.HttpHeaders headers = new org.springframework.http.HttpHeaders();
            headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);

            java.util.Map<String, Object> payload = new java.util.HashMap<>();
            payload.put("idUsuario", userId);
            payload.put("idCuenta", this.selectedAccountId);
            payload.put("numerador", this.selectedPair);
            payload.put("denominador", this.selectedPair2);
            payload.put("usarTSL", Boolean.TRUE.equals(this.ratioUsarTSL));

            org.springframework.http.HttpEntity<java.util.Map<String, Object>> requestEntity = new org.springframework.http.HttpEntity<>(payload, headers);
            String url = backendUrl + "/api/v1/user-ratios/update-tsl";
            org.springframework.http.ResponseEntity<String> response = restTemplate.postForEntity(url, requestEntity, String.class);
            if (response.getStatusCode().is2xxSuccessful()) {
                loadUserRatiosList();
                String estado = Boolean.TRUE.equals(this.ratioUsarTSL) ? "Activado" : "Desactivado";
                javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                        new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_INFO,
                                "Trailing Stop Loss", "TSL " + estado + " para " + this.selectedPair + "/" + this.selectedPair2));
            }
        } catch (Exception e) {
            log.error("Error al actualizar ratioUsarTSL: {}", e.getMessage());
        }
    }

    private String tipoEntrada = "Selectiva";
    public String getTipoEntrada() { return tipoEntrada != null ? tipoEntrada : "Selectiva"; }
    public void setTipoEntrada(String tipoEntrada) { this.tipoEntrada = tipoEntrada; }

    public void onTipoEntradaChange() {
        log.info("▶ Tipo de Entrada cambiado a: {}", this.tipoEntrada);
        if (this.ratioExistsInDb) {
            guardarRatio();
        }
        analyzePair();
    }

    public void disableAllUserRatios() {
        if (isReadOnly()) {
            log.warn("⚠️ Intento de deshabilitar ratios bloqueado: Modo solo lectura.");
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_WARN,
                            "Modo Solo Lectura", "No puedes modificar configuraciones de otro usuario."));
            return;
        }
        try {
            Integer userId = null;
            if (this.nuevaCuentaUsuarioId != null && securityBean != null && securityBean.isAdmin()) {
                userId = this.nuevaCuentaUsuarioId;
            } else if (securityBean != null) {
                userId = securityBean.getSelectedUserId() != null ? securityBean.getSelectedUserId() : securityBean.getIdUsuario();
            }
            if (userId == null) {
                userId = 1;
            }

            log.info("🛑 [Deshabilitar Ratios] Solicitando deshabilitar operar=0 para idUsuario={}", userId);
            String url = backendUrl + "/api/v1/user-ratios/disable-user-accounts/" + userId;
            RestTemplate restTemplate = SHARED_REST_TEMPLATE;
            org.springframework.http.HttpHeaders headers = new org.springframework.http.HttpHeaders();
            headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);
            org.springframework.http.HttpEntity<String> entity = new org.springframework.http.HttpEntity<>("{}", headers);
            org.springframework.http.ResponseEntity<String> response = restTemplate.postForEntity(url, entity, String.class);

            if (response.getStatusCode().is2xxSuccessful()) {
                log.info("✅ Operación automática de ratios deshabilitada exitosamente para usuario #{}", userId);
                this.operar = false;
                loadUserRatiosList();
                fetchUserRatioDetails();
                javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                        new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_INFO,
                                "Ratios Deshabilitados", "Se ha deshabilitado la generación automática de órdenes (operar = 0) para todos los ratios de las cuentas del usuario. Las posiciones abiertas permanecen intactas en mercado."));
            } else {
                javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                        new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_ERROR,
                                "Error", "El servidor no pudo deshabilitar los ratios del usuario."));
            }
        } catch (Exception e) {
            log.error("Error al deshabilitar ratios del usuario: {}", e.getMessage(), e);
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_ERROR,
                            "Error de Conexión", "Fallo al comunicar con el servidor: " + e.getMessage()));
        }
    }

    public void closeAllUserRatiosByRemote() {
        if (isReadOnly()) {
            log.warn("⚠️ Intento de cerrar todos los ratios bloqueado: Modo solo lectura para otro usuario.");
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_WARN,
                            "Modo Solo Lectura", "No puedes cerrar operaciones de otro usuario."));
            return;
        }
        try {
            Integer accId = this.selectedAccountId;
            if ((accId == null || accId == 0) && userAccountsCombo != null && !userAccountsCombo.isEmpty()) {
                accId = userAccountsCombo.get(0).getIdCuenta();
            }
            if (accId == null || accId == 0) {
                accId = 2;
            }
            log.info("🛑 [Cierre Masivo] Solicitando cierre de TODOS los ratios para idCuenta={}", accId);
            String url = backendUrl + "/api/v1/trades/close-all-ratios/" + accId;
            RestTemplate restTemplate = SHARED_REST_TEMPLATE;
            org.springframework.http.HttpHeaders headers = new org.springframework.http.HttpHeaders();
            headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);
            org.springframework.http.HttpEntity<String> entity = new org.springframework.http.HttpEntity<>("{}", headers);
            org.springframework.http.ResponseEntity<String> response = restTemplate.postForEntity(url, entity, String.class);

            if (response.getStatusCode().is2xxSuccessful()) {
                log.info("✅ Cierre masivo de ratios ejecutado exitosamente para cuenta #{}", accId);
                loadAllActiveCycles();
                loadUserAccounts();
                loadUserRatiosList();
                this.realTradesLoaded = false;
                init();
                javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                        new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_INFO,
                                "Cierre Masivo de Ratios", "Se han cerrado exitosamente todas las operaciones abiertas de los ratios del usuario."));
            } else {
                javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                        new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_ERROR,
                                "Error", "El servidor no pudo procesar el cierre masivo de ratios."));
            }
        } catch (Exception e) {
            log.error("Error al ejecutar cierre masivo de ratios: {}", e.getMessage(), e);
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_ERROR,
                            "Error de Conexión", "Fallo al comunicar con el servidor para cierre masivo: " + e.getMessage()));
        }
    }

    public void closeRatioPositionByRemote() {
        executeCloseRatioPositionByRemote(false);
    }

    public void rebalanceRatioPositionByRemote() {
        executeCloseRatioPositionByRemote(true);
    }

    private void executeCloseRatioPositionByRemote(boolean rebalancear) {
        log.info("▶ executeCloseRatioPositionByRemote ejecutado con ratioToClose='{}', rebalancear={}", this.ratioToClose, rebalancear);
        if (this.ratioToClose == null || this.ratioToClose.trim().isEmpty()) {
            log.warn("⚠️ ratioToClose es nulo o vacío");
            return;
        }
        ActiveCycleSummaryDto targetCycle = null;
        if (allActiveCycles != null) {
            for (ActiveCycleSummaryDto c : allActiveCycles) {
                if (this.ratioToClose.equalsIgnoreCase(c.getSetup()) || 
                    (c.getSetup() != null && c.getSetup().contains(this.ratioToClose))) {
                    targetCycle = c;
                    break;
                }
            }
        }
        if (targetCycle == null) {
            log.info("ℹ️ No se encontró targetCycle en la lista en memoria, creando objeto directo para '{}'", this.ratioToClose);
            targetCycle = new ActiveCycleSummaryDto();
            targetCycle.setSetup(this.ratioToClose);
        }
        closeRatioPosition(targetCycle, rebalancear);
    }

    public boolean isReadOnly() {
        if (securityBean != null && securityBean.getSelectedUserId() != null && securityBean.getIdUsuario() != null) {
            return !securityBean.getSelectedUserId().equals(securityBean.getIdUsuario());
        }
        return false;
    }

    public boolean isCanEdit() {
        return !isReadOnly();
    }

    public List<UserAccountDto> getUserAccountsCombo() {
        return userAccountsCombo;
    }

    public void setUserAccountsCombo(List<UserAccountDto> userAccountsCombo) {
        this.userAccountsCombo = userAccountsCombo;
    }

    public Integer getSelectedAccountId() {
        return selectedAccountId;
    }

    public void setSelectedAccountId(Integer selectedAccountId) {
        this.selectedAccountId = selectedAccountId;
    }

    public static class UserRatioDto implements java.io.Serializable {
        private Integer id;
        private Integer idUsuario;
        private Integer idCuenta;
        private String numerador;
        private String denominador;
        private String temporalidad;
        private Integer periodo;
        private Integer emaRapida;
        private Integer emaLenta;
        private Integer emaSugerida = 20;
        private Double carMultiplier = 1.0;
        private Boolean operar;
        private String createdAt;
        private Boolean hasOpenTrades = false;
        private Boolean cierreDivergencia = false;
        private String tipoCierre = "Tolerante";
        public String getTipoCierre() {
            if (tipoCierre == null || "Diferencia".equalsIgnoreCase(tipoCierre) || "Tolerante".equalsIgnoreCase(tipoCierre)) {
                return "Tolerante";
            }
            if ("Divergencia".equalsIgnoreCase(tipoCierre) || "Reactivo".equalsIgnoreCase(tipoCierre)) {
                return "Reactivo";
            }
            return "Sincrono";
        }
        public void setTipoCierre(String tipoCierre) { this.tipoCierre = tipoCierre; }
        private Double umbralDiferencia = 0.2;
        public Double getUmbralDiferencia() { return umbralDiferencia != null ? umbralDiferencia : 0.2; }
        public void setUmbralDiferencia(Double umbralDiferencia) { this.umbralDiferencia = umbralDiferencia; }
        private String tipoEntrada = "Selectiva";
        private String accionCierre = "Continua";
        public String getAccionCierre() { return accionCierre != null ? accionCierre : "Continua"; }
        public void setAccionCierre(String accionCierre) { this.accionCierre = accionCierre; }

        private Boolean salirBreakeven = false;
        public Boolean getSalirBreakeven() { return salirBreakeven != null ? salirBreakeven : false; }
        public Boolean isSalirBreakeven() { return salirBreakeven != null ? salirBreakeven : false; }
        public void setSalirBreakeven(Boolean salirBreakeven) { this.salirBreakeven = salirBreakeven; }

        public Boolean getHasOpenTrades() { return hasOpenTrades; }
        public Boolean isHasOpenTrades() { return hasOpenTrades; }
        public void setHasOpenTrades(Boolean hasOpenTrades) { this.hasOpenTrades = hasOpenTrades; }

        public Boolean getCierreDivergencia() { return cierreDivergencia != null ? cierreDivergencia : true; }
        public Boolean isCierreDivergencia() { return cierreDivergencia != null ? cierreDivergencia : true; }
        public void setCierreDivergencia(Boolean cierreDivergencia) { this.cierreDivergencia = cierreDivergencia; }

        public String getTipoEntrada() { return tipoEntrada != null ? tipoEntrada : "Selectiva"; }
        public void setTipoEntrada(String tipoEntrada) { this.tipoEntrada = tipoEntrada; }

        public Integer getId() { return id; }
        public void setId(Integer id) { this.id = id; }
        public Integer getIdUsuario() { return idUsuario; }
        public void setIdUsuario(Integer idUsuario) { this.idUsuario = idUsuario; }
        public Integer getIdCuenta() { return idCuenta; }
        public void setIdCuenta(Integer idCuenta) { this.idCuenta = idCuenta; }
        public String getNumerador() { return numerador; }
        public void setNumerador(String numerador) { this.numerador = numerador; }
        public String getDenominador() { return denominador; }
        public void setDenominador(String denominador) { this.denominador = denominador; }
        public String getTemporalidad() { return temporalidad; }
        public void setTemporalidad(String temporalidad) { this.temporalidad = temporalidad; }
        public Integer getPeriodo() { return periodo; }
        public void setPeriodo(Integer periodo) { this.periodo = periodo; }
        public Integer getDias() { return periodo; }
        public void setDias(Integer dias) { this.periodo = dias; }
        public Integer getEmaRapida() { return emaRapida; }
        public void setEmaRapida(Integer emaRapida) { this.emaRapida = emaRapida; }
        public Integer getEmaLenta() { return emaLenta; }
        public void setEmaLenta(Integer emaLenta) { this.emaLenta = emaLenta; }
        public Integer getEmaSugerida() { return emaSugerida != null ? emaSugerida : (emaLenta != null ? emaLenta : 20); }
        public void setEmaSugerida(Integer emaSugerida) { this.emaSugerida = emaSugerida; }
        public Double getCarMultiplier() { return carMultiplier != null ? carMultiplier : 1.0; }
        public void setCarMultiplier(Double carMultiplier) { this.carMultiplier = carMultiplier; }
        public Boolean getOperar() { return operar; }
        public void setOperar(Boolean operar) { this.operar = operar; }
        public String getCreatedAt() { return createdAt; }
        public void setCreatedAt(String createdAt) { this.createdAt = createdAt; }
        private Boolean borrado = false;
        public Boolean getBorrado() { return borrado; }
        public Boolean isBorrado() { return borrado; }
        public void setBorrado(Boolean borrado) { this.borrado = borrado; }

        private String origen = "MANUAL";
        private String estadoRecomendacion = "MANUAL";
        private String fechaRecomendacion;

        public String getOrigen() { return origen != null ? origen : "MANUAL"; }
        public void setOrigen(String origen) { this.origen = origen; }
        public String getEstadoRecomendacion() { return estadoRecomendacion != null ? estadoRecomendacion : "MANUAL"; }
        public void setEstadoRecomendacion(String estadoRecomendacion) { this.estadoRecomendacion = estadoRecomendacion; }
        public String getFechaRecomendacion() { return fechaRecomendacion; }
        public void setFechaRecomendacion(String fechaRecomendacion) { this.fechaRecomendacion = fechaRecomendacion; }
        public boolean isNuevaRecomendacion() { return "NUEVA".equalsIgnoreCase(estadoRecomendacion); }

        private Boolean filtroHorario = true;
        private String horaInicio = "08:00";
        private String horaFin = "16:00";
        private String horaInicio2 = "";
        private String horaFin2 = "";
        public Boolean getFiltroHorario() { return filtroHorario != null ? filtroHorario : true; }
        public Boolean isFiltroHorario() { return filtroHorario != null ? filtroHorario : true; }
        public void setFiltroHorario(Boolean filtroHorario) { this.filtroHorario = filtroHorario; }
        public String getHoraInicio() { return horaInicio != null && !horaInicio.trim().isEmpty() ? horaInicio : "08:00"; }
        public void setHoraInicio(String horaInicio) { this.horaInicio = horaInicio; }
        public String getHoraFin() { return horaFin != null && !horaFin.trim().isEmpty() ? horaFin : "16:00"; }
        public void setHoraFin(String horaFin) { this.horaFin = horaFin; }
        public String getHoraInicio2() { return horaInicio2 != null ? horaInicio2 : ""; }
        public void setHoraInicio2(String horaInicio2) { this.horaInicio2 = horaInicio2; }
        public String getHoraFin2() { return horaFin2 != null ? horaFin2 : ""; }
        public void setHoraFin2(String horaFin2) { this.horaFin2 = horaFin2; }

        private Boolean usarTSL = true;
        public Boolean getUsarTSL() { return usarTSL != null ? usarTSL : true; }
        public Boolean isUsarTSL() { return usarTSL != null ? usarTSL : true; }
        public void setUsarTSL(Boolean usarTSL) { this.usarTSL = usarTSL; }
        public Boolean getUsarTsl() { return getUsarTSL(); }
        public Boolean isUsarTsl() { return isUsarTSL(); }
        public void setUsarTsl(Boolean usarTsl) { setUsarTSL(usarTsl); }

        private Boolean esperarCierreVela = false;
        public Boolean getEsperarCierreVela() { return esperarCierreVela != null ? esperarCierreVela : false; }
        public void setEsperarCierreVela(Boolean esperarCierreVela) { this.esperarCierreVela = esperarCierreVela; }

        private Double minConfidence = 75.0;
        private Double minRr = 1.2;
        private Double maxRr = 1.5;
        private Boolean usarBreakEven = true;

        private Double multiplicadorRiesgo = 1.0;

        public Double getMultiplicadorRiesgo() { return multiplicadorRiesgo != null ? multiplicadorRiesgo : 1.0; }
        public void setMultiplicadorRiesgo(Double multiplicadorRiesgo) { this.multiplicadorRiesgo = multiplicadorRiesgo; }

        public Double getMinConfidence() { return minConfidence != null ? minConfidence : 75.0; }
        public void setMinConfidence(Double minConfidence) { this.minConfidence = minConfidence; }
        public Double getMinRr() { return minRr != null ? minRr : 1.2; }
        public void setMinRr(Double minRr) { this.minRr = minRr; }
        public Double getMaxRr() { return maxRr != null ? maxRr : 1.5; }
        public void setMaxRr(Double maxRr) { this.maxRr = maxRr; }
        public Boolean getUsarBreakEven() { return usarBreakEven != null ? usarBreakEven : true; }
        public Boolean isUsarBreakEven() { return usarBreakEven != null ? usarBreakEven : true; }
        public void setUsarBreakEven(Boolean usarBreakEven) { this.usarBreakEven = usarBreakEven; }

        private Double fixedMinA;
        private Double fixedMaxA;
        private Double fixedMinB;
        private Double fixedMaxB;

        public Double getFixedMinA() { return fixedMinA; }
        public void setFixedMinA(Double fixedMinA) { this.fixedMinA = fixedMinA; }
        public Double getFixedMaxA() { return fixedMaxA; }
        public void setFixedMaxA(Double fixedMaxA) { this.fixedMaxA = fixedMaxA; }
        public Double getFixedMinB() { return fixedMinB; }
        public void setFixedMinB(Double fixedMinB) { this.fixedMinB = fixedMinB; }
        public Double getFixedMaxB() { return fixedMaxB; }
        public void setFixedMaxB(Double fixedMaxB) { this.fixedMaxB = fixedMaxB; }

        private Double pnlPct = 0.0;
        private Double totalWeekMargin = 0.0;
        private Double netProfit = 0.0;
        private Double openPnl = 0.0;
        private Integer closedTrades = 0;
        private Integer openTrades = 0;
        private Integer winningTrades = 0;
        private Double winRate = 0.0;

        public Double getPnlPct() { return pnlPct != null ? pnlPct : 0.0; }
        public void setPnlPct(Double pnlPct) { this.pnlPct = pnlPct; }

        public Double getTotalWeekMargin() { return totalWeekMargin != null ? totalWeekMargin : 0.0; }
        public void setTotalWeekMargin(Double totalWeekMargin) { this.totalWeekMargin = totalWeekMargin; }

        private Boolean compatible = true;
        private String incompatibleReason = "";
        public Boolean getCompatible() { return compatible != null ? compatible : true; }
        public boolean isCompatible() { return compatible == null || compatible; }
        public void setCompatible(Boolean compatible) { this.compatible = compatible; }
        private Boolean insufficientCapital = false;
        private String insufficientCapitalReason = "";
        private Boolean lossUsdAlert = false;
        private Double lossUsdLimit = 0.0;
        private Double porcentajePerdida = 1.5;
        private Integer priorityRank = 999999;
        public Boolean getInsufficientCapital() { return insufficientCapital != null ? insufficientCapital : false; }
        public boolean isInsufficientCapital() { return Boolean.TRUE.equals(insufficientCapital); }
        public void setInsufficientCapital(Boolean insufficientCapital) { this.insufficientCapital = insufficientCapital; }
        public String getInsufficientCapitalReason() { return insufficientCapitalReason != null ? insufficientCapitalReason : ""; }
        public void setInsufficientCapitalReason(String insufficientCapitalReason) { this.insufficientCapitalReason = insufficientCapitalReason; }
        public Boolean getLossUsdAlert() { return lossUsdAlert != null ? lossUsdAlert : false; }
        public boolean isLossUsdAlert() { return Boolean.TRUE.equals(lossUsdAlert); }
        public void setLossUsdAlert(Boolean lossUsdAlert) { this.lossUsdAlert = lossUsdAlert; }
        public Double getLossUsdLimit() { return lossUsdLimit != null ? lossUsdLimit : 0.0; }
        public void setLossUsdLimit(Double lossUsdLimit) { this.lossUsdLimit = lossUsdLimit; }
        public Double getPorcentajePerdida() { return porcentajePerdida != null ? porcentajePerdida : 1.5; }
        public void setPorcentajePerdida(Double porcentajePerdida) { this.porcentajePerdida = porcentajePerdida; }
        public Integer getPriorityRank() { return priorityRank != null ? priorityRank : 999999; }
        public void setPriorityRank(Integer priorityRank) { this.priorityRank = priorityRank; }
        public String getSec1RowStyleClass() {
            if (!Boolean.TRUE.equals(this.compatible)) return "atalaia-row-incompatible";
            if (Boolean.TRUE.equals(this.insufficientCapital)) return "atalaia-row-insufficient-capital";
            return "";
        }
        public String getIncompatibleReason() { return incompatibleReason != null ? incompatibleReason : ""; }
        public void setIncompatibleReason(String incompatibleReason) { this.incompatibleReason = incompatibleReason; }

        public boolean isHasWeeklyActivity() {
            return getOpenTrades() > 0 || getClosedTrades() > 0 || getTotalWeekMargin() > 0.0;
        }

        public String getFormattedPlaPct() {
            if (!isHasWeeklyActivity() || pnlPct == null) return "0.0%";
            String sign = pnlPct > 0 ? "+" : "";
            return sign + String.format(java.util.Locale.US, "%.1f%%", pnlPct);
        }

        public String getFormattedPlaUsd() {
            if (!isHasWeeklyActivity()) return "$0";
            double np = getNetProfit();
            if (Math.abs(np) < 0.005) return "$0";
            String sign = np > 0 ? "+" : "-";
            return sign + "$" + String.format(java.util.Locale.US, "%,.2f", Math.abs(np));
        }

        public String getPlaUsdStyle() {
            String base = "font-size: 0.85rem; font-weight: 800; white-space: nowrap; ";
            if (isLossUsdAlert()) {
                return base + "background: #dc2626; color: #ffffff; border: 1.5px solid #991b1b; border-radius: 4px; padding: 1px 5px; display: inline-block; line-height: 1.1; font-weight: 900; box-shadow: 0 0 0 1px rgba(220, 38, 38, 0.25);";
            }
            if (!isHasWeeklyActivity()) return base + "color: #64748b;";
            double np = getNetProfit();
            if (np > 0.005) return base + "color: #059669;";
            if (np < -0.005) return base + "color: #dc2626;";
            return base + "color: #475569;";
        }

        public boolean isPlaAlert() {
            int closed = getClosedTrades();
            if (closed <= 0) return false;
            // Evaluar alerta rojo intenso SOLO sobre pérdidas realizadas (operaciones ya cerradas), nunca por flotante abierto
            double closedPnl = getNetProfit() - getOpenPnl();
            double mrg = getTotalWeekMargin();
            double closedPct = (mrg > 0.0) ? ((closedPnl / mrg) * 100.0) : 0.0;
            if (closedPnl >= 0.0 || closedPct >= 0.0) return false;
            int totalOps = closed + getOpenTrades();
            double wr = getWinRate();
            boolean lowWrHighSample = (closed >= 10 || totalOps >= 12) && wr <= 25.0;
            boolean severeWeeklyLoss = (closed >= 8) && closedPct <= -50.0;
            boolean zeroWrHeavyLoss = (closed >= 5) && wr <= 0.01 && closedPct <= -100.0;
            return lowWrHighSample || severeWeeklyLoss || zeroWrHeavyLoss;
        }

        public String getPlaBadgeStyle() {
            String base = "font-size: 0.90rem; padding: 1px 4px; font-weight: 800; border-radius: 4px; display: inline-block; line-height: 1.1; ";
            if (isPlaAlert()) {
                return base + "background: #dc2626; color: #ffffff; border: 1.5px solid #991b1b; font-weight: 900; box-shadow: 0 0 0 1px rgba(220, 38, 38, 0.25);";
            }
            if (!isHasWeeklyActivity()) {
                return base + "background: rgba(100, 116, 139, 0.08); color: #64748b; border: 1px solid #cbd5e1;";
            }
            double pct = getPnlPct();
            if (pct > 0.0) {
                return base + "background: rgba(16, 185, 129, 0.15); color: #059669; border: 1px solid #10b981;";
            }
            if (pct < 0.0) {
                return base + "background: rgba(239, 68, 68, 0.15); color: #dc2626; border: 1px solid #f87171;";
            }
            return base + "background: rgba(100, 116, 139, 0.12); color: #475569; border: 1px solid #94a3b8;";
        }

        public String getPlaBadgeTooltip() {
            double np = getNetProfit();
            String npSign = np >= 0.0 ? "+" : "-";
            String pnlFmt = npSign + "$" + String.format(java.util.Locale.US, "%,.2f", Math.abs(np));
            String mrgFmt = "$" + String.format(java.util.Locale.US, "%,.2f", getTotalWeekMargin());
            if (isLossUsdAlert()) {
                return String.format(java.util.Locale.US,
                    "🛑 LÍMITE DE PÉRDIDA EXCEDIDO: PnL Semana %s <= -$%,.2f (%.2f%% del capital). Emisora desactivada automáticamente (Operar = OFF).",
                    pnlFmt, getLossUsdLimit(), getPorcentajePerdida());
            }
            if (isPlaAlert()) {
                return String.format(java.util.Locale.US,
                    "⚠ ALERTA DE DESEMPEÑO: %d ops cerradas (WR %.0f%%) · PnL Semana: %s (%s sobre margen %s). Acción recomendada: desactivar (Operar = OFF) en esta estrategia o recalibrar en temporalidad mayor.",
                    getClosedTrades(), getWinRate(), pnlFmt, getFormattedPlaPct(), mrgFmt);
            }
            return String.format(java.util.Locale.US,
                "P&L Acumulado Semana (Dom - Sáb) | PnL Total (Abiertas + Cerradas): %s / Margen: %s (%s) | Abiertas: %d · Cerradas: %d (WR %.0f%%)",
                pnlFmt, mrgFmt, getFormattedPlaPct(), getOpenTrades(), getClosedTrades(), getWinRate());
        }

        public Double getNetProfit() { return netProfit != null ? netProfit : 0.0; }
        public void setNetProfit(Double netProfit) { this.netProfit = netProfit; }

        public Double getOpenPnl() { return openPnl != null ? openPnl : 0.0; }
        public void setOpenPnl(Double openPnl) { this.openPnl = openPnl; }

        public Integer getClosedTrades() { return closedTrades != null ? closedTrades : 0; }
        public void setClosedTrades(Integer closedTrades) { this.closedTrades = closedTrades; }

        public Integer getOpenTrades() { return openTrades != null ? openTrades : 0; }
        public void setOpenTrades(Integer openTrades) { this.openTrades = openTrades; }

        public Integer getWinningTrades() { return winningTrades != null ? winningTrades : 0; }
        public void setWinningTrades(Integer winningTrades) { this.winningTrades = winningTrades; }

        public Double getWinRate() { return winRate != null ? winRate : 0.0; }
        public void setWinRate(Double winRate) { this.winRate = winRate; }

        public String getFormattedWinRate() {
            if (closedTrades == null || closedTrades <= 0 || winRate == null) return "0%";
            return String.format(java.util.Locale.US, "%.0f%%", winRate);
        }

        private Double estimatedCrossPnl = 0.0;
        private Double crossProgressPct = 0.0;

        public Double getEstimatedCrossPnl() { return estimatedCrossPnl != null ? estimatedCrossPnl : 0.0; }
        public void setEstimatedCrossPnl(Double estimatedCrossPnl) { this.estimatedCrossPnl = estimatedCrossPnl; }

        public Double getCrossProgressPct() { return crossProgressPct != null ? crossProgressPct : 0.0; }
        public void setCrossProgressPct(Double crossProgressPct) { this.crossProgressPct = crossProgressPct; }

        public String getFormattedCrossProgress() {
            if (!getHasOpenTrades()) return "—";
            double pct = getCrossProgressPct();
            String sign = pct > 0 ? "+" : "";
            return sign + String.format(java.util.Locale.US, "%.0f%%", pct);
        }

        public String getFormattedPnlPct() {
            if (pnlPct == null) return "0.0%";
            String sign = pnlPct > 0 ? "+" : "";
            return sign + String.format(java.util.Locale.US, "%.1f%%", pnlPct);
        }

        public String getPnlPctColor() {
            if (pnlPct == null || Math.abs(pnlPct) < 0.001) return "#64748b";
            return pnlPct > 0 ? "#16a34a" : "#dc2626";
        }

        // --- CAMPOS BREAKOUT (Ruptura de Rango Apertura) ---
        private String sesion = "NY";
        private Integer duracionRangoMin = 15;
        private Boolean usarEma200 = true;
        private Boolean usarImpulseMacd = true;
        private Double cuerpoVelaMin = 0.60;

        public String getSesion() { return sesion != null ? sesion : "NY"; }
        public void setSesion(String sesion) { this.sesion = sesion; }
        public Integer getDuracionRangoMin() { return duracionRangoMin != null ? duracionRangoMin : 15; }
        public void setDuracionRangoMin(Integer duracionRangoMin) { this.duracionRangoMin = duracionRangoMin; }
        public Boolean getUsarEma200() { return usarEma200 != null ? usarEma200 : true; }
        public Boolean isUsarEma200() { return getUsarEma200(); }
        public void setUsarEma200(Boolean usarEma200) { this.usarEma200 = usarEma200; }
        private String modoEntrada = "OB_RETEST";
        public String getModoEntrada() { return (modoEntrada != null && !modoEntrada.trim().isEmpty()) ? modoEntrada : "OB_RETEST"; }
        public void setModoEntrada(String modoEntrada) { this.modoEntrada = modoEntrada; }
        public Boolean getUsarImpulseMacd() { return usarImpulseMacd != null ? usarImpulseMacd : true; }
        public Boolean isUsarImpulseMacd() { return getUsarImpulseMacd(); }
        public void setUsarImpulseMacd(Boolean usarImpulseMacd) { this.usarImpulseMacd = usarImpulseMacd; }
        public Double getCuerpoVelaMin() { return cuerpoVelaMin != null ? cuerpoVelaMin : 0.60; }
        public void setCuerpoVelaMin(Double cuerpoVelaMin) { this.cuerpoVelaMin = cuerpoVelaMin; }

        // --- CAMPOS SILVER BULLET (Sentinel ICT: Sweep + MSS + FVG) ---
        private String ventana = "ALL";
        private Double minAdx = 15.0;
        private Boolean usarFiltroHtf = false;

        public String getVentana() { return ventana != null ? ventana : "ALL"; }
        public void setVentana(String ventana) { this.ventana = ventana; }
        public String getVentanaShort() {
            String v = getVentana().toUpperCase();
            if ("LONDON_OPEN".equals(v)) return "LDN";
            if ("NY_OPENING".equals(v)) return "NY Open";
            if ("NY_AM".equals(v)) return "NY AM";
            if ("NY_PM".equals(v)) return "NY PM";
            return "TODAS";
        }
        public void setFvgMinPct(Double fvgMinPct) { this.fvgMinPct = fvgMinPct; }
        public Double getMinAdx() { return minAdx != null ? minAdx : 15.0; }
        public void setMinAdx(Double minAdx) { this.minAdx = minAdx; }
        public Boolean getUsarFiltroHtf() { return usarFiltroHtf != null ? usarFiltroHtf : false; }
        public Boolean isUsarFiltroHtf() { return getUsarFiltroHtf(); }
        public void setUsarFiltroHtf(Boolean usarFiltroHtf) { this.usarFiltroHtf = usarFiltroHtf; }

        // --- CAMPOS QTREND (Sentinel SuperTrend + Q-Trend EMAs) ---
        private Integer supertrendPeriod = 10;
        private Double supertrendMultiplier = 3.0;
        private Integer qtrendFast = 11;
        private Integer qtrendSlow = 26;
        private Integer maxCrossAge = 3;
        private Integer emaFast = 9;
        private Integer emaSlow = 21;
        private Integer adxPeriod = 14;
        private Double fvgMinPct = 0.0001;
        private Double displacementPct = 0.0005;
        private Double atrMult = 1.5;
        public Double getAtrMult() { return atrMult != null ? atrMult : 1.5; }
        public void setAtrMult(Double v) { this.atrMult = v; }
        private Double bodyRatio = 0.75;
        private Double confirmRatio = 0.30;
        public Double getFvgMinPct() { return fvgMinPct != null ? fvgMinPct : 0.0001; }
        public Double getDisplacementPct() { return displacementPct != null ? displacementPct : 0.0005; }
        public void setDisplacementPct(Double v) { this.displacementPct = v; }
        public Double getBodyRatio() { return bodyRatio != null ? bodyRatio : 0.75; }
        public void setBodyRatio(Double v) { this.bodyRatio = v; }
        public Double getConfirmRatio() { return confirmRatio != null ? confirmRatio : 0.30; }
        public void setConfirmRatio(Double v) { this.confirmRatio = v; }
        public Integer getEmaFast() { return emaFast != null ? emaFast : 9; }
        public void setEmaFast(Integer emaFast) { this.emaFast = emaFast; }
        public Integer getEmaSlow() { return emaSlow != null ? emaSlow : 21; }
        public void setEmaSlow(Integer emaSlow) { this.emaSlow = emaSlow; }
        public Integer getAdxPeriod() { return adxPeriod != null ? adxPeriod : 14; }
        public void setAdxPeriod(Integer adxPeriod) { this.adxPeriod = adxPeriod; }
        private Boolean usarFiltroAtr = true;

        public Integer getSupertrendPeriod() { return supertrendPeriod != null ? supertrendPeriod : 10; }
        public void setSupertrendPeriod(Integer supertrendPeriod) { this.supertrendPeriod = supertrendPeriod; }
        public Double getSupertrendMultiplier() { return supertrendMultiplier != null ? supertrendMultiplier : 3.0; }
        public void setSupertrendMultiplier(Double supertrendMultiplier) { this.supertrendMultiplier = supertrendMultiplier; }
        public Integer getQtrendFast() { return qtrendFast != null ? qtrendFast : 11; }
        public void setQtrendFast(Integer qtrendFast) { this.qtrendFast = qtrendFast; }
        public Integer getQtrendSlow() { return qtrendSlow != null ? qtrendSlow : 26; }
        public void setQtrendSlow(Integer qtrendSlow) { this.qtrendSlow = qtrendSlow; }
        public Integer getMaxCrossAge() { return maxCrossAge != null ? maxCrossAge : 3; }
        public void setMaxCrossAge(Integer maxCrossAge) { this.maxCrossAge = maxCrossAge; }
        public Boolean getUsarFiltroAtr() { return usarFiltroAtr != null ? usarFiltroAtr : true; }
        public Boolean isUsarFiltroAtr() { return getUsarFiltroAtr(); }
        public void setUsarFiltroAtr(Boolean usarFiltroAtr) { this.usarFiltroAtr = usarFiltroAtr; }

        // --- CAMPOS ICHIMOKU (Sentinel Kinko Hyo Cloud + Doble Kumo HTF) ---
        private Integer tenkanPeriod = 9;
        private Integer kijunPeriod = 26;
        private Integer senkouPeriod = 52;
        private Integer displacement = 26;
        private Boolean usarFiltroBb = false;

        public Integer getTenkanPeriod() { return tenkanPeriod != null ? tenkanPeriod : 9; }
        public void setTenkanPeriod(Integer tenkanPeriod) { this.tenkanPeriod = tenkanPeriod; }
        public Integer getKijunPeriod() { return kijunPeriod != null ? kijunPeriod : 26; }
        public void setKijunPeriod(Integer kijunPeriod) { this.kijunPeriod = kijunPeriod; }
        public Integer getSenkouPeriod() { return senkouPeriod != null ? senkouPeriod : 52; }
        public void setSenkouPeriod(Integer senkouPeriod) { this.senkouPeriod = senkouPeriod; }
        public Integer getDisplacement() { return displacement != null ? displacement : 26; }
        public void setDisplacement(Integer displacement) { this.displacement = displacement; }
        public Boolean getUsarFiltroBb() { return usarFiltroBb != null ? usarFiltroBb : false; }
        public Boolean isUsarFiltroBb() { return getUsarFiltroBb(); }
        public void setUsarFiltroBb(Boolean usarFiltroBb) { this.usarFiltroBb = usarFiltroBb; }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            UserRatioDto that = (UserRatioDto) o;
            return id != null && id.equals(that.id);
        }

        @Override
        public int hashCode() {
            return id != null ? id.hashCode() : 0;
        }
    }

    public static class BreakoutOptimizerDto implements java.io.Serializable {
        private String symbol;
        private String recommendation = "NEUTRAL";
        private String recBadge = "badge-warning";
        private String sesion = "NY";
        private String horaInicio = "09:30";
        private Integer duracionRangoMin = 15;
        private String horaFin = "12:00";
        private Double minRr = 1.0;
        private Boolean usarEma200 = true;
        private Double winRate = 0.0;
        private Double profitFactor = 0.0;
        private Double netProfit = 0.0;
        private Double maxDrawdownPct = 0.0;
        private Integer totalTrades = 0;
        private Double score = 0.0;

        public String getSymbol() { return symbol; }
        public void setSymbol(String symbol) { this.symbol = symbol; }
        public String getRecommendation() { return recommendation; }
        public void setRecommendation(String recommendation) { this.recommendation = recommendation; }
        public String getRecBadge() { return recBadge; }
        public void setRecBadge(String recBadge) { this.recBadge = recBadge; }
        public String getSesion() { return sesion; }
        public void setSesion(String sesion) { this.sesion = sesion; }
        public String getHoraInicio() { return horaInicio; }
        public void setHoraInicio(String horaInicio) { this.horaInicio = horaInicio; }
        public Integer getDuracionRangoMin() { return duracionRangoMin; }
        public void setDuracionRangoMin(Integer duracionRangoMin) { this.duracionRangoMin = duracionRangoMin; }
        public String getHoraFin() { return horaFin; }
        public void setHoraFin(String horaFin) { this.horaFin = horaFin; }
        public Double getMinRr() { return minRr; }
        public void setMinRr(Double minRr) { this.minRr = minRr; }
        public Boolean getUsarEma200() { return usarEma200; }
        public void setUsarEma200(Boolean usarEma200) { this.usarEma200 = usarEma200; }
        public Double getWinRate() { return winRate; }
        public void setWinRate(Double winRate) { this.winRate = winRate; }
        public Double getProfitFactor() { return profitFactor; }
        public void setProfitFactor(Double profitFactor) { this.profitFactor = profitFactor; }
        public Double getNetProfit() { return netProfit; }
        public void setNetProfit(Double netProfit) { this.netProfit = netProfit; }
        public Double getMaxDrawdownPct() { return maxDrawdownPct; }
        public void setMaxDrawdownPct(Double maxDrawdownPct) { this.maxDrawdownPct = maxDrawdownPct; }
        public Integer getTotalTrades() { return totalTrades; }
        public void setTotalTrades(Integer totalTrades) { this.totalTrades = totalTrades; }
        public Double getScore() { return score; }
        public void setScore(Double score) { this.score = score; }
        public boolean isRecomendada() { return "RECOMENDADA".equalsIgnoreCase(recommendation); }
    }

    public static class SilverBulletOptimizerDto implements java.io.Serializable {
        private String symbol;
        private String recommendation = "NEUTRAL";
        private String ventana = "ALL";
        private Double fvgMinPct = 0.0001;
        private Double minAdx = 15.0;
        private Double minRr = 1.5;
        private Boolean usarFiltroHtf = false;
        private Double winRate = 0.0;
        private Double profitFactor = 0.0;
        private Double netProfit = 0.0;
        private Double maxDrawdownPct = 0.0;
        private Integer totalTrades = 0;
        private Double score = 0.0;

        public String getSymbol() { return symbol; }
        public void setSymbol(String symbol) { this.symbol = symbol; }
        public String getRecommendation() { return recommendation; }
        public void setRecommendation(String recommendation) { this.recommendation = recommendation; }
        public String getVentana() { return ventana; }
        public void setVentana(String ventana) { this.ventana = ventana; }
        public Double getFvgMinPct() { return fvgMinPct; }
        public void setFvgMinPct(Double fvgMinPct) { this.fvgMinPct = fvgMinPct; }
        public Double getMinAdx() { return minAdx; }
        public void setMinAdx(Double minAdx) { this.minAdx = minAdx; }
        public Double getMinRr() { return minRr; }
        public void setMinRr(Double minRr) { this.minRr = minRr; }
        public Boolean getUsarFiltroHtf() { return usarFiltroHtf; }
        public void setUsarFiltroHtf(Boolean usarFiltroHtf) { this.usarFiltroHtf = usarFiltroHtf; }
        public Double getWinRate() { return winRate; }
        public void setWinRate(Double winRate) { this.winRate = winRate; }
        public Double getProfitFactor() { return profitFactor; }
        public void setProfitFactor(Double profitFactor) { this.profitFactor = profitFactor; }
        public Double getNetProfit() { return netProfit; }
        public void setNetProfit(Double netProfit) { this.netProfit = netProfit; }
        public Double getMaxDrawdownPct() { return maxDrawdownPct; }
        public void setMaxDrawdownPct(Double maxDrawdownPct) { this.maxDrawdownPct = maxDrawdownPct; }
        public Integer getTotalTrades() { return totalTrades; }
        public void setTotalTrades(Integer totalTrades) { this.totalTrades = totalTrades; }
        public Double getScore() { return score; }
        public void setScore(Double score) { this.score = score; }
        public boolean isRecomendada() { return "RECOMENDADA".equalsIgnoreCase(recommendation); }
    }

    public static class QTrendOptimizerDto implements java.io.Serializable {
        private String symbol;
        private String recommendation = "NEUTRAL";
        private Integer supertrendPeriod = 10;
        private Double supertrendMultiplier = 3.0;
        private Integer qtrendFast = 11;
        private Integer qtrendSlow = 26;
        private Double minRr = 1.5;
        private Double winRate = 0.0;
        private Double profitFactor = 0.0;
        private Double netProfit = 0.0;
        private Double maxDrawdownPct = 0.0;
        private Integer totalTrades = 0;
        private Double score = 0.0;

        public String getSymbol() { return symbol; }
        public void setSymbol(String symbol) { this.symbol = symbol; }
        public String getRecommendation() { return recommendation; }
        public void setRecommendation(String recommendation) { this.recommendation = recommendation; }
        public Integer getSupertrendPeriod() { return supertrendPeriod; }
        public void setSupertrendPeriod(Integer supertrendPeriod) { this.supertrendPeriod = supertrendPeriod; }
        public Double getSupertrendMultiplier() { return supertrendMultiplier; }
        public void setSupertrendMultiplier(Double supertrendMultiplier) { this.supertrendMultiplier = supertrendMultiplier; }
        public Integer getQtrendFast() { return qtrendFast; }
        public void setQtrendFast(Integer qtrendFast) { this.qtrendFast = qtrendFast; }
        public Integer getQtrendSlow() { return qtrendSlow; }
        public void setQtrendSlow(Integer qtrendSlow) { this.qtrendSlow = qtrendSlow; }
        public Double getMinRr() { return minRr; }
        public void setMinRr(Double minRr) { this.minRr = minRr; }
        public Double getWinRate() { return winRate; }
        public void setWinRate(Double winRate) { this.winRate = winRate; }
        public Double getProfitFactor() { return profitFactor; }
        public void setProfitFactor(Double profitFactor) { this.profitFactor = profitFactor; }
        public Double getNetProfit() { return netProfit; }
        public void setNetProfit(Double netProfit) { this.netProfit = netProfit; }
        public Double getMaxDrawdownPct() { return maxDrawdownPct; }
        public void setMaxDrawdownPct(Double maxDrawdownPct) { this.maxDrawdownPct = maxDrawdownPct; }
        public Integer getTotalTrades() { return totalTrades; }
        public void setTotalTrades(Integer totalTrades) { this.totalTrades = totalTrades; }
        public Double getScore() { return score; }
        public void setScore(Double score) { this.score = score; }
        public boolean isRecomendada() { return "RECOMENDADA".equalsIgnoreCase(recommendation); }
    }

    public static class IchimokuOptimizerDto implements java.io.Serializable {
        private String symbol;
        private String recommendation = "NEUTRAL";
        private Integer tenkanPeriod = 9;
        private Integer kijunPeriod = 26;
        private Integer senkouPeriod = 52;
        private Double minRr = 1.5;
        private Double winRate = 0.0;
        private Double profitFactor = 0.0;
        private Double netProfit = 0.0;
        private Double maxDrawdownPct = 0.0;
        private Integer totalTrades = 0;
        private Double score = 0.0;

        public String getSymbol() { return symbol; }
        public void setSymbol(String symbol) { this.symbol = symbol; }
        public String getRecommendation() { return recommendation; }
        public void setRecommendation(String recommendation) { this.recommendation = recommendation; }
        public Integer getTenkanPeriod() { return tenkanPeriod; }
        public void setTenkanPeriod(Integer tenkanPeriod) { this.tenkanPeriod = tenkanPeriod; }
        public Integer getKijunPeriod() { return kijunPeriod; }
        public void setKijunPeriod(Integer kijunPeriod) { this.kijunPeriod = kijunPeriod; }
        public Integer getSenkouPeriod() { return senkouPeriod; }
        public void setSenkouPeriod(Integer senkouPeriod) { this.senkouPeriod = senkouPeriod; }
        public Double getMinRr() { return minRr; }
        public void setMinRr(Double minRr) { this.minRr = minRr; }
        public Double getWinRate() { return winRate; }
        public void setWinRate(Double winRate) { this.winRate = winRate; }
        public Double getProfitFactor() { return profitFactor; }
        public void setProfitFactor(Double profitFactor) { this.profitFactor = profitFactor; }
        public Double getNetProfit() { return netProfit; }
        public void setNetProfit(Double netProfit) { this.netProfit = netProfit; }
        public Double getMaxDrawdownPct() { return maxDrawdownPct; }
        public void setMaxDrawdownPct(Double maxDrawdownPct) { this.maxDrawdownPct = maxDrawdownPct; }
        public Integer getTotalTrades() { return totalTrades; }
        public void setTotalTrades(Integer totalTrades) { this.totalTrades = totalTrades; }
        public Double getScore() { return score; }
        public void setScore(Double score) { this.score = score; }
        public boolean isRecomendada() { return "RECOMENDADA".equalsIgnoreCase(recommendation); }
    }

        private String activeAccordionIndex = "0";

    public String getActiveAccordionIndex() {
        return activeAccordionIndex;
    }

    public void setActiveAccordionIndex(String activeAccordionIndex) {
        this.activeAccordionIndex = activeAccordionIndex;
    }

    private int activeMainTabIndex = 0;
    private boolean crucesEmaLoaded = false;
    private boolean realTradesLoaded = false;

    public int getActiveMainTabIndex() { return activeMainTabIndex; }
    public void setActiveMainTabIndex(int activeMainTabIndex) { this.activeMainTabIndex = activeMainTabIndex; }
    public boolean isCrucesEmaLoaded() { return crucesEmaLoaded; }
    public void setCrucesEmaLoaded(boolean crucesEmaLoaded) { this.crucesEmaLoaded = crucesEmaLoaded; }
    public boolean isRealTradesLoaded() { return realTradesLoaded; }
    public void setRealTradesLoaded(boolean realTradesLoaded) { this.realTradesLoaded = realTradesLoaded; }

    public void onMainTabChange(org.primefaces.event.TabChangeEvent event) {
        if (event == null || event.getTab() == null) return;
        org.primefaces.component.tabview.Tab activeTab = event.getTab();
        org.primefaces.component.tabview.TabView tabView = (org.primefaces.component.tabview.TabView) event.getComponent();

        int tabIdx = 0;
        int activeIdx = 0;
        for (javax.faces.component.UIComponent comp : tabView.getChildren()) {
            if (comp instanceof org.primefaces.component.tabview.Tab) {
                if (comp.equals(activeTab)) {
                    activeIdx = tabIdx;
                    break;
                }
                tabIdx++;
            }
        }
        this.activeMainTabIndex = activeIdx;
        String title = activeTab.getTitle();
        log.info("▶ onMainTabChange: tabIdx={}, título='{}'", activeIdx, title);

        boolean isBacktest = (activeIdx == 2) || (title != null && title.toLowerCase().contains("backtest"));
        boolean isHechos = (activeIdx == 3) || (title != null && title.toLowerCase().contains("hechos"));

        if (isBacktest) {
            this.activeMainTabIndex = 2;
            if (!crucesEmaLoaded || signalBtTotalBars == null || signalBtTotalBars == 0) {
                loadCrucesEmaAnalysis();
                if (signalBtTotalBars != null && signalBtTotalBars > 0) {
                    this.crucesEmaLoaded = true;
                }
                org.primefaces.PrimeFaces.current().ajax().update(
                        "aetherForm:mainTabView:crucesEmaWrapper",
                        "aetherForm:signalBtComparisonCurveJsonData",
                        "aetherForm:signalBtHistoryJsonData",
                        "aetherForm:signalBtTradesJsonData",
                        "aetherForm:signalBtFixedMinA",
                        "aetherForm:signalBtFixedMaxA",
                        "aetherForm:signalBtFixedMinB",
                        "aetherForm:signalBtFixedMaxB",
                        "aetherForm:signalBtCalibStartDate",
                        "aetherForm:signalBtCalibEndDate"
                );
            }
            org.primefaces.PrimeFaces.current().executeScript("setTimeout(function(){ if(typeof renderSignalBtNormalizedChart==='function') renderSignalBtNormalizedChart(); if(typeof renderSignalComparisonChart==='function') renderSignalComparisonChart(); }, 60);");
        } else if (isHechos) {
            this.activeMainTabIndex = 3;
            if (!realTradesLoaded) {
                loadRealTradesMovimientos();
                this.realTradesLoaded = true;
                org.primefaces.PrimeFaces.current().ajax().update("aetherForm:mainTabView:movimientosWrapper", "aetherForm:realTradesEquityCurveJsonData");
                org.primefaces.PrimeFaces.current().executeScript("setTimeout(renderRealTradesEquityChart, 60);");
            }
        } else if (activeIdx == 0 || activeIdx == 1) {
            org.primefaces.PrimeFaces.current().executeScript("setTimeout(renderAetherChart, 50);");
        }
    }

    public void onTabChange(org.primefaces.event.TabChangeEvent event) {
        if (event != null && event.getTab() != null) {
            String title = event.getTab().getTitle();
            if (title != null && title.contains("1.")) {
                this.activeAccordionIndex = "0";
                loadUserAccounts();
                loadUserRatiosList();
            } else if (title != null && title.contains("2.")) {
                this.activeAccordionIndex = "1";
                loadCatalogo();
                fetchUserRatioDetails();
            } else if (title != null && title.contains("3.")) {
                this.activeAccordionIndex = "2";
                loadUserAccounts();
                loadAllActiveCycles();
            }
            log.info("Sección de Configuración del dashboard cambiada a: {} (index={}), datos recargados desde BD", title, activeAccordionIndex);
        }
    }

    private List<UserRatioDto> userRatiosList = new ArrayList<>();
    private UserRatioDto selectedUserRatio;

    public List<UserRatioDto> getUserRatiosList() {
        sortSec1ByPlaDescThenAlpha(userRatiosList);
        return userRatiosList;
    }

    public void setUserRatiosList(List<UserRatioDto> userRatiosList) {
        this.userRatiosList = userRatiosList;
    }

    public static class StrategyPortfolioPlaDto implements Serializable {
        private static final long serialVersionUID = 1L;
        private final double plaPct;
        private final double totalPnl;
        private final double totalMargin;
        private final int activeCount;
        private final int openTrades;
        private final int closedTrades;
        private final boolean hasActivity;

        public StrategyPortfolioPlaDto(double plaPct, double totalPnl, double totalMargin,
                                       int activeCount, int openTrades, int closedTrades, boolean hasActivity) {
            this.plaPct = plaPct;
            this.totalPnl = totalPnl;
            this.totalMargin = totalMargin;
            this.activeCount = activeCount;
            this.openTrades = openTrades;
            this.closedTrades = closedTrades;
            this.hasActivity = hasActivity;
        }

        public double getPlaPct() { return plaPct; }
        public double getTotalPnl() { return totalPnl; }
        public double getTotalMargin() { return totalMargin; }
        public int getActiveCount() { return activeCount; }
        public boolean isHasActivity() { return hasActivity; }

        public String getFormattedPlaPct() {
            if (!hasActivity) return "0.0%";
            String sign = plaPct > 0.0001 ? "+" : "";
            return sign + String.format(java.util.Locale.US, "%.1f%%", plaPct);
        }

        public String getFormattedTotalPnl() {
            if (!hasActivity && Math.abs(totalPnl) < 0.005) return "$0.00";
            String sign = totalPnl > 0.005 ? "+" : (totalPnl < -0.005 ? "-" : "");
            return sign + "$" + String.format(java.util.Locale.US, "%,.2f", Math.abs(totalPnl));
        }

        public String getLabel() {
            return getFormattedPlaPct() + " · " + getFormattedTotalPnl();
        }

        public String getBadgeStyle() {
            String base = "font-size: 1.05rem; padding: 2px 8px; font-weight: 800; border-radius: 6px; display: inline-flex; align-items: center; gap: 3px; white-space: nowrap; line-height: 1.15; letter-spacing: -0.2px; ";
            if (!hasActivity) {
                return base + "background: rgba(100, 116, 139, 0.08); color: #64748b; border: 1px solid #cbd5e1;";
            }
            if (totalPnl > 0.005) {
                return base + "background: rgba(16, 185, 129, 0.14); color: #059669; border: 1px solid #10b981;";
            }
            if (totalPnl < -0.005) {
                return base + "background: rgba(239, 68, 68, 0.14); color: #dc2626; border: 1px solid #f87171;";
            }
            return base + "background: rgba(100, 116, 139, 0.12); color: #475569; border: 1px solid #94a3b8;";
        }

        public String getTooltip() {
            return String.format(java.util.Locale.US,
                "Portafolio activo (%d emisora%s) | PnL Semana (Dom - Sáb): %s / Margen: $%,.2f (%s) | Abiertas: %d · Cerradas: %d",
                activeCount, activeCount == 1 ? "" : "s",
                getFormattedTotalPnl(), totalMargin, getFormattedPlaPct(),
                openTrades, closedTrades);
        }
    }

    public StrategyPortfolioPlaDto getStrategyPortfolioPla(String strategy) {
        String key = strategy != null ? strategy.trim().toUpperCase(java.util.Locale.ROOT) : "";
        List<UserRatioDto> list;
        switch (key) {
            case "RATIOS":
            case "RATIO":
                list = this.userRatiosList;
                break;
            case "CART":
            case "RIDER":
                list = this.userCartList;
                break;
            case "SNIPER":
                list = this.userSniperList;
                break;
            case "BREAKOUT":
                list = this.userBreakoutList;
                break;
            case "SILVERBULLET":
                list = this.userSilverBulletList;
                break;
            case "QTREND":
                list = this.userQTrendList;
                break;
            case "ICHIMOKU":
                list = this.userIchimokuList;
                break;
            case "VWAP":
                list = this.userVwapList;
                break;
            case "PATRON4H":
                list = this.userPatron4hList;
                break;
            case "SPEEDBOT":
                list = this.userSpeedBotList;
                break;
            default:
                list = java.util.Collections.emptyList();
        }
        double totalPnl = 0.0;
        double totalMargin = 0.0;
        int activeCount = 0;
        int openTrades = 0;
        int closedTrades = 0;
        boolean hasActivity = false;
        if (list != null) {
            for (UserRatioDto dto : list) {
                if (dto == null) continue;
                if (!Boolean.TRUE.equals(dto.getOperar())) continue;
                activeCount++;
                totalPnl += dto.getNetProfit();
                totalMargin += dto.getTotalWeekMargin();
                openTrades += dto.getOpenTrades();
                closedTrades += dto.getClosedTrades();
                if (dto.isHasWeeklyActivity()) {
                    hasActivity = true;
                }
            }
        }
        double plaPct = (totalMargin > 0.0) ? (totalPnl / totalMargin) * 100.0 : 0.0;
        return new StrategyPortfolioPlaDto(plaPct, totalPnl, totalMargin, activeCount, openTrades, closedTrades, hasActivity);
    }

    public UserRatioDto getSelectedUserRatio() {
        return selectedUserRatio;
    }

    public void setSelectedUserRatio(UserRatioDto selectedUserRatio) {
        this.selectedUserRatio = selectedUserRatio;
    }


    // --- Parámetros de Calibración (Entrada camelCase) ---
    private String selectedPair = "EUR/USD"; // Par A (Numerador)
    private String selectedPair2 = "GBP/USD"; // Par B (Denominador) — ratio sintético A/B
    private static final java.util.concurrent.ExecutorService DENOM_RETURN_EXECUTOR =
            java.util.concurrent.Executors.newFixedThreadPool(2, r -> {
                Thread t = new Thread(r, "atalaia-denom-returns");
                t.setDaemon(true);
                return t;
            });

    private Map<String, String> denominatorReturnsMap = new java.util.concurrent.ConcurrentHashMap<>();
    private Map<String, Boolean> denominatorIsPositiveMap = new java.util.concurrent.ConcurrentHashMap<>();
    private Map<String, DenominatorOptimizationDto> denominatorOptimizationsMap = new java.util.concurrent.ConcurrentHashMap<>();
    private volatile String lastDenominatorsReturnSignature = "";
    private volatile long lastDenominatorsReturnTime = 0;
    private volatile String inFlightDenominatorsSignature = "";
    private Double amplitude = 1.5;
    private Double freq = 0.05;
    private Double phase = 1.2;
    private Double offset = 0.2;
    private Double r = 0.06;
    private Double tYears = 45.0 / 252.0;
    private Integer sigmaWindow = 30;
    private Integer smaPeriodParam = 2;
    private Integer emaSlowPeriodParam = 15;
    private Integer histogramBins = 15;

    // --- Temporada y Periodo Histórico ---
    private String timeframe = "1d";
    private Integer daysBack = 180;
    private Boolean operar = true;
    private Boolean ratioExistsInDb = false;
    private boolean hasActiveTradesInDb = false;

    public boolean isHasActiveTradesInDb() { return hasActiveTradesInDb; }
    public boolean getHasActiveTradesInDb() { return hasActiveTradesInDb; }
    public void setHasActiveTradesInDb(boolean hasActiveTradesInDb) { this.hasActiveTradesInDb = hasActiveTradesInDb; }

    public Boolean getRatioExistsInDb() {
        return ratioExistsInDb;
    }

    public void setRatioExistsInDb(Boolean ratioExistsInDb) {
        this.ratioExistsInDb = ratioExistsInDb;
    }

    public Boolean getOperar() {
        return operar;
    }

    public void setOperar(Boolean operar) {
        this.operar = operar;
    }
    private java.util.Date startDate;
    private java.util.Date endDate;

    public Integer getDaysBack() {
        return daysBack;
    }

    public void setDaysBack(Integer daysBack) {
        this.daysBack = daysBack;
    }

    public void onDaysBackChange() {
        calculateStartDateFromPeriods();
        this.crucesEmaLoaded = false;
        loadDenominatorsReturns();
        analyzePair();
    }

    public java.util.Date getEffectiveEndDate() {
        if (this.endDate == null) {
            return new java.util.Date();
        }
        java.util.Calendar calEnd = java.util.Calendar.getInstance();
        calEnd.setTime(this.endDate);

        java.util.Calendar now = java.util.Calendar.getInstance();
        if (calEnd.get(java.util.Calendar.YEAR) == now.get(java.util.Calendar.YEAR) &&
            calEnd.get(java.util.Calendar.DAY_OF_YEAR) == now.get(java.util.Calendar.DAY_OF_YEAR)) {
            return now.getTime();
        }
        if (calEnd.after(now)) {
            return now.getTime();
        }
        if (calEnd.get(java.util.Calendar.HOUR_OF_DAY) == 0 &&
            calEnd.get(java.util.Calendar.MINUTE) == 0 &&
            calEnd.get(java.util.Calendar.SECOND) == 0) {
            calEnd.set(java.util.Calendar.HOUR_OF_DAY, 23);
            calEnd.set(java.util.Calendar.MINUTE, 59);
            calEnd.set(java.util.Calendar.SECOND, 59);
        }
        return calEnd.getTime();
    }

    public void calculateStartDateFromPeriods() {
        if (daysBack != null && daysBack > 0) {
            String createdAtStr = null;
            if (selectedUserRatio != null && selectedUserRatio.getCreatedAt() != null && !selectedUserRatio.getCreatedAt().trim().isEmpty()) {
                createdAtStr = selectedUserRatio.getCreatedAt();
            }
            if (createdAtStr != null) {
                java.util.Date eff = calculateEffectiveStartDate(createdAtStr, this.timeframe, this.daysBack);
                if (eff != null) {
                    this.startDate = eff;
                    log.info("calculateStartDateFromPeriods: fecha inicio fijada desde createdAt ({}) - {} {}: {}",
                            createdAtStr, this.daysBack, this.timeframe, this.startDate);
                    return;
                }
            }

            java.util.Date effEnd = getEffectiveEndDate();
            java.util.Calendar cal = java.util.Calendar.getInstance();
            cal.setTime(effEnd);

            String tf = (timeframe != null) ? timeframe.toLowerCase().trim() : "1h";
            if (tf.equals("1h") || tf.equals("1H")) {
                int calHours = (int) Math.ceil(daysBack * 1.5) + 48;
                cal.add(java.util.Calendar.HOUR_OF_DAY, -calHours);
            } else if (tf.equals("4h") || tf.equals("4H")) {
                int calHours = (int) Math.ceil(daysBack * 4 * 1.5) + 48;
                cal.add(java.util.Calendar.HOUR_OF_DAY, -calHours);
            } else if (tf.equals("15min") || tf.equals("15m")) {
                int calMinutes = (int) Math.ceil(daysBack * 15 * 1.5) + 2880;
                cal.add(java.util.Calendar.MINUTE, -calMinutes);
            } else if (tf.equals("30min") || tf.equals("30m")) {
                int calMinutes = (int) Math.ceil(daysBack * 30 * 1.5) + 2880;
                cal.add(java.util.Calendar.MINUTE, -calMinutes);
            } else if (tf.equals("1week") || tf.equals("1w") || tf.equals("1W")) {
                cal.add(java.util.Calendar.WEEK_OF_YEAR, -daysBack);
            } else if (tf.equals("1month") || tf.equals("1m") || tf.equals("1M")) {
                cal.add(java.util.Calendar.MONTH, -daysBack);
            } else { // "1d"
                int calDays = (int) Math.ceil(daysBack * 1.45) + 2;
                cal.add(java.util.Calendar.DAY_OF_YEAR, -calDays);
            }
            this.startDate = cal.getTime();
        }
    }

    public String getTimeframeUnitLabel() {
        if (timeframe == null) return "horas";
        String tf = timeframe.toLowerCase().trim();
        switch (tf) {
            case "1month": case "1m": return "meses";
            case "1week": case "1w": return "semanas";
            case "1d": return "días";
            case "4h": return "periodos (4h)";
            case "15min": case "15m": return "periodos (15m)";
            case "30min": case "30m": return "periodos (30m)";
            case "1h": default: return "horas";
        }
    }

    public java.util.Date getStartDate() {
        return startDate;
    }

    public void setStartDate(java.util.Date startDate) {
        this.startDate = startDate;
    }

    public java.util.Date getEndDate() {
        return endDate;
    }

    public void setEndDate(java.util.Date endDate) {
        this.endDate = endDate;
    }

    public Double gettYears() {
        return this.tYears;
    }

    public void settYears(Double tYears) {
        this.tYears = tYears;
    } 

    // --- KPIs del Último Registro (Resultados de Salida) ---
    private Double currentPrice = 0.0; // Precio del ratio sintético (Par A / Par B)
    private Double syntheticRatioLatest = 0.0; // Mismo que currentPrice, alias semántico
    private Double logReturnLatest = 0.0;
    private Double vol7DAnnualized = 0.0;
    private Double vol60DAnnualized = 0.0;
    private Double strikeAvg20 = 0.0;
    private Double cicloStLatest = 0.0;
    private Double bsCallLatest = 0.0;
    private Double bsPutLatest = 0.0;

    // --- Label del ratio activo (ej. "EUR/USD / GBP/USD") ---
    private String ratioLabel = "Ratio";

    // --- Señal Direccional ---
    private String arbitrageSignal = "Sin Señal";
    private String arbitrageType = "NEUTRAL";

    // JSON String del historial para alimentar Chart.js
    private String historyJson = "[]";
    private String analysisResult;

    // --- Modelos para Análisis Conductual ---
    private BarChartModel prob3PasosModel = createEmptyBarChartModel();
    private BarChartModel velStModel = createEmptyBarChartModel();
    private BarChartModel velLtModel = createEmptyBarChartModel();

    // --- Distribución Estadística (Campana de Gauss) ---
    private Double zScoreA = 0.0;
    private Double zScoreB = 0.0;
    private Double zScoreDiff = 0.0;
    private LineChartModel gaussianModel = createEmptyLineChartModel();
    private BarChartModel histogramModel = createEmptyBarChartModel();
    private Double macdLineLatest = 0.0;
    private Double macdSignalLatest = 0.0;
    private Double macdHistLatest = 0.0;
    private LineChartModel macdModel = createEmptyLineChartModel();

    private static LineChartModel createEmptyLineChartModel() {
        LineChartModel model = new LineChartModel();
        ChartData data = new ChartData();
        model.setData(data);
        return model;
    }

    private static BarChartModel createEmptyBarChartModel() {
        BarChartModel model = new BarChartModel();
        ChartData data = new ChartData();
        model.setData(data);
        return model;
    }

    @Value("${atalaia.backend.url:http://localhost:8004}")
    private String backendUrl;

    @PostConstruct
    public void init() {
        log.info("Inicializando DashboardBean Holográfico (Aether UI)...");
        // Fecha fin = hoy (siempre)
        this.endDate = new java.util.Date();

        loadCatalogo();
        loadUserAccounts();
        loadUserRatiosList();
        // Carga de ciclos optimizada: si existen ratios, se delega a onSelectUserRatio para evitar duplicidad
        if (userRatiosList == null || userRatiosList.isEmpty()) {
            loadAllActiveCycles();
        }

        // Auto-seleccionar ratio: si ya hay uno seleccionado o activo, preservarlo; de lo contrario, el primero
        if (userRatiosList != null && !userRatiosList.isEmpty()) {
            UserRatioDto targetRatio = null;
            if (this.selectedUserRatio != null && this.selectedUserRatio.getId() != null) {
                for (UserRatioDto r : userRatiosList) {
                    if (this.selectedUserRatio.getId().equals(r.getId())) {
                        targetRatio = r;
                        break;
                    }
                }
            }
            if (targetRatio == null && this.selectedPair != null && this.selectedPair2 != null) {
                for (UserRatioDto r : userRatiosList) {
                    if (this.selectedPair.equalsIgnoreCase(r.getNumerador()) && this.selectedPair2.equalsIgnoreCase(r.getDenominador())) {
                        targetRatio = r;
                        break;
                    }
                }
            }
            if (targetRatio == null) {
                targetRatio = userRatiosList.get(0);
                log.info("init(): Auto-seleccionando primer ratio por defecto: {} / {} (dias={}, createdAt={})",
                        targetRatio.getNumerador(), targetRatio.getDenominador(), targetRatio.getDias(), targetRatio.getCreatedAt());
            } else {
                log.info("init(): Preservando ratio activo: {} / {} (id={}, dias={}, createdAt={})",
                        targetRatio.getNumerador(), targetRatio.getDenominador(), targetRatio.getId(), targetRatio.getDias(), targetRatio.getCreatedAt());
            }
            String currentAccordion = this.activeAccordionIndex;
            onSelectUserRatio(targetRatio);
            if (currentAccordion != null && !currentAccordion.isEmpty()) {
                this.activeAccordionIndex = currentAccordion;
            }
        } else {
            // Sin ratios en BD: aplicar defaults
            this.daysBack = 180;
            this.timeframe = "1h";
            calculateStartDateFromPeriods();
            fetchUserRatioDetails();
            loadCorrelationsForSelectedPair();
            loadDenominatorsReturns();
            analyzePair();
        }
        // Lazy-load: las demás estrategias se cargan bajo demanda en selectStrategy()
    }

    public void refreshDashboard() {
        log.info("Refrescando DashboardBean Holográfico...");
        this.endDate = new java.util.Date();

        loadCatalogo();
        loadUserAccounts();
        loadUserRatiosList();
        // Carga de ciclos optimizada: si existen ratios, se delega a onSelectUserRatio para evitar duplicidad
        if (userRatiosList == null || userRatiosList.isEmpty()) {
            loadAllActiveCycles();
        }

        // Preservar el ratio que el usuario estaba revisando
        if (userRatiosList != null && !userRatiosList.isEmpty()) {
            UserRatioDto targetRatio = null;
            if (this.selectedUserRatio != null && this.selectedUserRatio.getId() != null) {
                for (UserRatioDto r : userRatiosList) {
                    if (this.selectedUserRatio.getId().equals(r.getId())) {
                        targetRatio = r;
                        break;
                    }
                }
            }
            if (targetRatio == null && this.selectedPair != null && this.selectedPair2 != null) {
                for (UserRatioDto r : userRatiosList) {
                    if (this.selectedPair.equalsIgnoreCase(r.getNumerador()) && this.selectedPair2.equalsIgnoreCase(r.getDenominador())) {
                        targetRatio = r;
                        break;
                    }
                }
            }
            if (targetRatio == null) {
                targetRatio = userRatiosList.get(0);
                log.info("refreshDashboard(): Auto-seleccionando primer ratio por defecto: {} / {}", targetRatio.getNumerador(), targetRatio.getDenominador());
            } else {
                log.info("refreshDashboard(): Preservando ratio actualmente en revisión: {} / {} (id={})",
                        targetRatio.getNumerador(), targetRatio.getDenominador(), targetRatio.getId());
            }
            String currentAccordion = this.activeAccordionIndex;
            onSelectUserRatio(targetRatio);
            if (currentAccordion != null && !currentAccordion.isEmpty()) {
                this.activeAccordionIndex = currentAccordion;
            }
        } else {
            this.daysBack = 180;
            this.timeframe = "1h";
            calculateStartDateFromPeriods();
            fetchUserRatioDetails();
            loadCorrelationsForSelectedPair();
            loadDenominatorsReturns();
            analyzePair();
        }
        strategyLoadedAt.clear();
        marginHealthLastFetchTs.clear();
        if ("CART".equals(this.activeStrategy)) {
            initCartState();
        } else if ("SNIPER".equals(this.activeStrategy)) {
            initSniperState();
        } else if ("BREAKOUT".equals(this.activeStrategy)) {
            initBreakoutState();
        } else if ("SILVERBULLET".equals(this.activeStrategy)) {
            initSilverBulletState();
        } else if ("QTREND".equals(this.activeStrategy)) {
            initQTrendState();
        } else if ("ICHIMOKU".equals(this.activeStrategy)) {
            initIchimokuState();
        } else if ("VWAP".equals(this.activeStrategy)) {
            initVwapState();
        } else if ("PATRON4H".equals(this.activeStrategy)) {
            initPatron4hState();
        } else if ("SPEEDBOT".equals(this.activeStrategy)) {
            initSpeedBotState();
        }
    }

    private final java.util.Map<Integer, Long> marginHealthLastFetchTs = new java.util.concurrent.ConcurrentHashMap<>();
    private Integer lastMarginHealthAccountId = null;

    public void loadAccountMarginHealth(Integer idCuenta) {
        if (idCuenta == null || idCuenta <= 0) return;
        Long prevTs = marginHealthLastFetchTs.get(idCuenta);
        if (prevTs != null && (System.currentTimeMillis() - prevTs) < 5_000L && idCuenta.equals(this.lastMarginHealthAccountId)) {
            return;
        }
        this.lastMarginHealthAccountId = idCuenta;
        marginHealthLastFetchTs.put(idCuenta, System.currentTimeMillis());
        try {
            RestTemplate restTemplate = SHARED_REST_TEMPLATE;
            ObjectMapper mapper = SHARED_MAPPER;
            String url = backendUrl + "/api/v1/cuentas/" + idCuenta + "/margin-health";
            String respStr = restTemplate.getForObject(url, String.class);
            if (respStr != null && !respStr.trim().isEmpty()) {
                JsonNode n = mapper.readTree(respStr);
                this.accountRealCapital = n.path("capital").asDouble(0.0);
                this.accountRealTotalMargin = n.path("totalMargin").asDouble(0.0);
                this.accountRealEquity = n.path("equity").asDouble(0.0);
                this.accountRealFloatingPnl = n.path("floatingPnl").asDouble(0.0);
                this.accountRealMarginIndicator = n.path("marginIndicator").asDouble(0.0);
                this.accountRealMinMargin = n.path("minMarginRequired").asDouble(200.0);
                this.accountRealCanOperate = n.path("canOperate").asBoolean(true);
                this.accountPctBlindaje = n.path("pctBlindaje").asDouble(30.0);
                JsonNode bNode = n.path("buckets");
                if (bNode.isObject()) {
                    JsonNode bc = bNode.path("CONSERVADOR");
                    this.bucketConsPct = bc.path("pct").asDouble(40.0);
                    this.bucketConsUsed = bc.path("used").asDouble(0.0);
                    this.bucketConsMax = bc.path("max").asDouble(0.0);
                    this.bucketConsAvail = bc.path("available").asDouble(0.0);
                    this.bucketConsCanOperate = bc.path("canOperate").asBoolean(false);

                    JsonNode bm = bNode.path("MODERADO");
                    this.bucketModPct = bm.path("pct").asDouble(30.0);
                    this.bucketModUsed = bm.path("used").asDouble(0.0);
                    this.bucketModMax = bm.path("max").asDouble(0.0);
                    this.bucketModAvail = bm.path("available").asDouble(0.0);
                    this.bucketModCanOperate = bm.path("canOperate").asBoolean(false);

                    JsonNode ba = bNode.path("AGRESIVO");
                    this.bucketAgrPct = ba.path("pct").asDouble(30.0);
                    this.bucketAgrUsed = ba.path("used").asDouble(0.0);
                    this.bucketAgrMax = ba.path("max").asDouble(0.0);
                    this.bucketAgrAvail = ba.path("available").asDouble(0.0);
                    this.bucketAgrCanOperate = ba.path("canOperate").asBoolean(false);
                }
            }
        } catch (Exception ex) {
            log.error("Error al cargar margin-health de cuenta {}: {}", idCuenta, ex.getMessage());
        }
    }

    public void loadAllActiveCycles() {
        this.allActiveCycles = new ArrayList<>();
        Integer idCuenta = selectedAccountId;
        if (idCuenta == null) {
            return;
        }
        loadAccountMarginHealth(idCuenta);
        try {
            RestTemplate restTemplate = SHARED_REST_TEMPLATE;
            ObjectMapper mapper = SHARED_MAPPER;
            String url = backendUrl + "/api/v1/trades/active-summary/" + idCuenta;
            String responseStr = restTemplate.getForObject(url, String.class);
            if (responseStr != null && !responseStr.trim().isEmpty()) {
                JsonNode rootNode = mapper.readTree(responseStr);
                if (rootNode.isArray()) {
                    for (JsonNode n : rootNode) {
                        ActiveCycleSummaryDto dto = new ActiveCycleSummaryDto();
                        dto.setSetup(n.path("setup").asText(""));
                        dto.setPairA(n.path("pairA").asText(""));
                        dto.setPairB(n.path("pairB").asText(""));
                        if (dto.getSetup() == null || !dto.getSetup().contains("-") || dto.getPairA().trim().isEmpty() || dto.getPairB().trim().isEmpty()) {
                            continue; // Exclusivo para posiciones de ratio (2 patas)
                        }
                        dto.setHasActiveCycle(n.path("hasActiveCycle").asBoolean(true));
                        dto.setTotalOpenTrades(n.path("totalOpenTrades").asInt(0));
                        dto.setTotalMargin(n.path("totalMargin").asDouble(0.0));
                        dto.setMarginA(n.path("marginA").asDouble(0.0));
                        dto.setMarginB(n.path("marginB").asDouble(0.0));
                        dto.setPnlA(n.path("pnlA").asDouble(0.0));
                        dto.setPnlB(n.path("pnlB").asDouble(0.0));
                        dto.setTotalPnl(n.path("totalPnl").asDouble(0.0));
                        dto.setReturnPct(n.path("returnPct").asDouble(0.0));
                        dto.setDirection(n.path("direction").asText(""));
                        dto.setFirstEntryDate(n.path("firstEntryDate").asText(""));
                        dto.setLastEntryDate(n.path("lastEntryDate").asText(""));
                        dto.setTimeframe(n.path("timeframe").asText("1d"));
                        dto.setIsWin(dto.getTotalPnl() >= 0);
                        dto.setSizeA(n.path("sizeA").asDouble(0.0));
                        dto.setSizeB(n.path("sizeB").asDouble(0.0));
                        dto.setAvgEntryPriceA(n.path("avgEntryPriceA").asDouble(0.0));
                        dto.setAvgEntryPriceB(n.path("avgEntryPriceB").asDouble(0.0));
                        dto.setCurrentPriceA(n.path("currentPriceA").asDouble(0.0));
                        dto.setCurrentPriceB(n.path("currentPriceB").asDouble(0.0));
                        dto.setDirA(n.path("dirA").asText("BUY"));
                        dto.setDirB(n.path("dirB").asText("SELL"));
                        dto.setHasCoverageA(n.path("hasCoverageA").asBoolean(false));
                        dto.setHasCoverageB(n.path("hasCoverageB").asBoolean(false));
                        dto.setCoverageSizeA(n.path("coverageSizeA").asDouble(0.0));
                        dto.setCoverageSizeB(n.path("coverageSizeB").asDouble(0.0));
                        dto.setCoverageMarginA(n.path("coverageMarginA").asDouble(0.0));
                        dto.setCoverageMarginB(n.path("coverageMarginB").asDouble(0.0));
                        dto.setCoveragePnlA(n.path("coveragePnlA").asDouble(0.0));
                        dto.setCoveragePnlB(n.path("coveragePnlB").asDouble(0.0));
                        dto.setCoverageReturnPctA(n.path("coverageReturnPctA").asDouble(0.0));
                        dto.setCoverageReturnPctB(n.path("coverageReturnPctB").asDouble(0.0));
                        dto.setCoverageDirA(n.path("coverageDirA").asText(""));
                        dto.setCoverageDirB(n.path("coverageDirB").asText(""));
                        dto.setCoverageTypeA(n.path("coverageTypeA").asText(""));
                        dto.setCoverageTypeB(n.path("coverageTypeB").asText(""));
                        dto.setMinus10PriceA(n.path("minus10PriceA").asDouble(0.0));
                        dto.setMinus10PriceB(n.path("minus10PriceB").asDouble(0.0));

                        JsonNode tradesNode = n.path("trades");
                        if (tradesNode.isArray()) {
                            List<ActiveTradeItemDto> tList = new ArrayList<>();
                            for (JsonNode tn : tradesNode) {
                                ActiveTradeItemDto item = new ActiveTradeItemDto();
                                item.setIdTrade(tn.path("idTrade").asInt());
                                item.setSymbol(tn.path("symbol").asText(""));
                                item.setDirection(tn.path("direction").asText(""));
                                item.setSize(tn.path("size").asDouble());
                                item.setEntryPrice(tn.path("entryPrice").asDouble());
                                item.setCurrentPrice(tn.path("currentPrice").asDouble());
                                item.setMargin(tn.path("margin").asDouble());
                                item.setPnl(tn.path("pnl").asDouble());
                                item.setOpenTime(tn.path("openTime").asText(""));
                                item.setStrategy(tn.path("strategy").asText("RATIO"));
                                tList.add(item);
                            }
                            dto.setTrades(tList);
                        }
                        JsonNode egNode = n.path("entryGroups");
                        if (egNode.isArray()) {
                            List<ActiveEntryGroupDto> egList = new ArrayList<>();
                            for (JsonNode egn : egNode) {
                                ActiveEntryGroupDto eg = new ActiveEntryGroupDto();
                                eg.setDate(egn.path("date").asText(""));
                                eg.setOpenTime(egn.path("openTime").asText(""));
                                eg.setCandleTime(egn.path("candleTime").asText(""));
                                eg.setBadgeLabel(egn.path("badgeLabel").asText(""));
                                eg.setFullLabel(egn.path("fullLabel").asText(""));
                                eg.setSizeA(egn.path("sizeA").asDouble(0.0));
                                eg.setSizeB(egn.path("sizeB").asDouble(0.0));
                                eg.setWeightedPriceA(egn.path("weightedPriceA").asDouble(0.0));
                                eg.setWeightedPriceB(egn.path("weightedPriceB").asDouble(0.0));
                                eg.setDirA(egn.path("dirA").asText("BUY"));
                                eg.setDirB(egn.path("dirB").asText("SELL"));
                                eg.setTradeCount(egn.path("tradeCount").asInt(1));
                                egList.add(eg);
                            }
                            dto.setEntryGroups(egList);
                        }
                        allActiveCycles.add(dto);
                    }
                }
            }
            log.info("Cargados {} ciclos de posiciones activas para idCuenta {}", allActiveCycles.size(), idCuenta);
        } catch (Exception e) {
            log.error("Error al cargar allActiveCycles desde backend: {}", e.getMessage());
        }
    }

    public void selectRatioFromActiveCycle(ActiveCycleSummaryDto cycle) {
        if (cycle == null) return;
        log.info("Seleccionado ratio desde Posiciones Activas: {} / {} (setup={})", cycle.getPairA(), cycle.getPairB(), cycle.getSetup());
        if (cycle.getPairA() != null && !cycle.getPairA().isEmpty()) {
            this.selectedPair = cycle.getPairA();
        }
        if (cycle.getPairB() != null && !cycle.getPairB().isEmpty()) {
            this.selectedPair2 = cycle.getPairB();
        }
        loadCorrelationsForSelectedPair();

        UserRatioDto matchingRatio = null;
        if (userRatiosList != null) {
            for (UserRatioDto ur : userRatiosList) {
                if (ur.getNumerador() != null && ur.getDenominador() != null) {
                    if ((ur.getNumerador().equalsIgnoreCase(selectedPair) && ur.getDenominador().equalsIgnoreCase(selectedPair2))
                        || (ur.getNumerador().equalsIgnoreCase(selectedPair2) && ur.getDenominador().equalsIgnoreCase(selectedPair))) {
                        matchingRatio = ur;
                        break;
                    }
                }
            }
        }

        if (matchingRatio != null) {
            log.info("Encontrado matching en userRatiosList: temporalidad={}, periodo={}, fast={}, slow={}",
                    matchingRatio.getTemporalidad(), matchingRatio.getPeriodo(), matchingRatio.getEmaRapida(), matchingRatio.getEmaLenta());
            this.selectedUserRatio = matchingRatio;
            if (matchingRatio.getTemporalidad() != null && !matchingRatio.getTemporalidad().trim().isEmpty()) {
                this.timeframe = matchingRatio.getTemporalidad().trim();
            }
            if (matchingRatio.getPeriodo() != null && matchingRatio.getPeriodo() > 0) {
                this.daysBack = matchingRatio.getPeriodo();
            }
            if (matchingRatio.getEmaRapida() != null && matchingRatio.getEmaRapida() > 0) {
                this.smaPeriodParam = matchingRatio.getEmaRapida();
            }
            if (matchingRatio.getEmaLenta() != null && matchingRatio.getEmaLenta() > 0) {
                this.emaSlowPeriodParam = matchingRatio.getEmaLenta();
            }
            
            if (matchingRatio.getCreatedAt() != null && !matchingRatio.getCreatedAt().isEmpty()) {
                this.startDate = calculateEffectiveStartDate(matchingRatio.getCreatedAt(), this.timeframe, this.daysBack);
                log.info("START DATE (Posiciones Activas) configurada restando {} periodos ({}) a createdAt ({}): {}", this.daysBack, this.timeframe, matchingRatio.getCreatedAt(), this.startDate);
            } else {
                this.startDate = null;
            }
            this.operar = Boolean.TRUE.equals(matchingRatio.getOperar());
            this.ratioExistsInDb = true;
            this.hasActiveTradesInDb = true;
            this.crucesEmaLoaded = false;
            loadDenominatorsReturns();
            analyzePair();
        } else {
            if (cycle.getTimeframe() != null && !cycle.getTimeframe().isEmpty()) {
                this.timeframe = cycle.getTimeframe();
            }
            fetchUserRatioDetails();
        }

        this.activeAccordionIndex = "1";
        analyzePair();
    }

    public void onDatesOrTimeframeChange() {
        if (endDate == null) {
            endDate = new java.util.Date();
        }
        if (timeframe == null) {
            timeframe = "1h";
        }
        calculateStartDateFromPeriods();
        this.crucesEmaLoaded = false;
        loadDenominatorsReturns();
        analyzePair();
    }

    public void onManualDateChange() {
        this.crucesEmaLoaded = false;
        loadDenominatorsReturns();
        analyzePair();
    }

    public void onSmaChange() {
        this.crucesEmaLoaded = false;
    }

    /**
     * Carga el catálogo de símbolos desde la base de datos a través de la API REST
     * del backend.
     */
    public void loadCatalogo() {
        try {
            long now = System.currentTimeMillis();
            if (cachedCatalogo != null && !cachedCatalogo.isEmpty() && (now - cachedCatalogoTimestamp < CATALOGO_TTL_MS)) {
                this.availablePairs = new ArrayList<>(cachedCatalogo);
                log.info("Catálogo recuperado instantáneamente desde caché en memoria ({} símbolos).", this.availablePairs.size());
                setDefaultPairsSelection();
                return;
            }

            log.info("Cargando catálogo de símbolos desde el backend...");
            RestTemplate restTemplate = SHARED_REST_TEMPLATE;
            String url = backendUrl + "/api/v1/catalogo";
            log.info("Llamando a FastAPI para catálogo: {}", url);

            RatioSymbolDto[] pairsArray = restTemplate.getForObject(url, RatioSymbolDto[].class);
            this.availablePairs = new ArrayList<>();
            if (pairsArray != null) {
                for (RatioSymbolDto pair : pairsArray) {
                    this.availablePairs.add(pair);
                }
            }
            cachedCatalogo = new ArrayList<>(this.availablePairs);
            cachedCatalogoTimestamp = now;
            log.info("Catálogo cargado con éxito y almacenado en caché. Total símbolos: {}", this.availablePairs.size());

            setDefaultPairsSelection();
        } catch (Exception e) {
            log.error("Error al cargar el catálogo de símbolos desde el backend", e);
            this.availablePairs = (cachedCatalogo != null) ? new ArrayList<>(cachedCatalogo) : new ArrayList<>();
        }
    }

    private void setDefaultPairsSelection() {
        if (!this.availablePairs.isEmpty()) {
            boolean foundA = false, foundB = false;
            for (RatioSymbolDto p : this.availablePairs) {
                if (p.getPairName() != null && p.getPairName().equals(selectedPair))
                    foundA = true;
                if (p.getPairName() != null && p.getPairName().equals(selectedPair2))
                    foundB = true;
            }
            if (!foundA && this.availablePairs.size() >= 1)
                selectedPair = this.availablePairs.get(0).getPairName();
            if (!foundB && this.availablePairs.size() >= 2)
                selectedPair2 = this.availablePairs.get(1).getPairName();
            else if (!foundB && this.availablePairs.size() >= 1)
                selectedPair2 = this.availablePairs.get(0).getPairName();
        }
    }

    public List<RatioSymbolDto> getAvailablePairs() {
        return availablePairs;
    }

    public List<RatioSymbolDto> getSymbolsCatalog() {
        return availablePairs;
    }

    public void setAvailablePairs(List<RatioSymbolDto> availablePairs) {
        this.availablePairs = availablePairs;
    }

    public List<String> getSymbolList() {
        List<String> list = new ArrayList<>();
        if (availablePairs != null) {
            for (RatioSymbolDto p : availablePairs) {
                if (p != null && p.getPairName() != null && !p.getPairName().trim().isEmpty()) {
                    list.add(p.getPairName());
                }
            }
        }
        return list;
    }

    
    public void loadRealTradesMovimientos() {
        if (selectedPair == null || selectedPair.isEmpty() || selectedPair2 == null || selectedPair2.trim().isEmpty()) {
            return;
        }
        try {
            log.info("Cargando movimientos reales para {} / {} (idCuenta={})...", selectedPair, selectedPair2, selectedAccountId);
            RestTemplate restTemplate = SHARED_REST_TEMPLATE;
            ObjectMapper mapper = SHARED_MAPPER;

            java.text.SimpleDateFormat sdf = new java.text.SimpleDateFormat("yyyy-MM-dd HH:mm:ss");
            String dateParams = "";
            if (!realTradesAllHistory) {
                if (getRealTradesStartDate() != null) {
                    java.util.Calendar c1 = java.util.Calendar.getInstance();
                    c1.setTime(getRealTradesStartDate());
                    c1.set(java.util.Calendar.HOUR_OF_DAY, 0);
                    c1.set(java.util.Calendar.MINUTE, 0);
                    c1.set(java.util.Calendar.SECOND, 0);
                    dateParams += "&startDate=" + java.net.URLEncoder.encode(sdf.format(c1.getTime()), "UTF-8");
                }
                if (getRealTradesEndDate() != null) {
                    java.util.Calendar c2 = java.util.Calendar.getInstance();
                    c2.setTime(getRealTradesEndDate());
                    c2.set(java.util.Calendar.HOUR_OF_DAY, 23);
                    c2.set(java.util.Calendar.MINUTE, 59);
                    c2.set(java.util.Calendar.SECOND, 59);
                    dateParams += "&endDate=" + java.net.URLEncoder.encode(sdf.format(c2.getTime()), "UTF-8");
                }
            }

            String url = String.format(
                    "%s/api/v1/trades/movimientos/%s?pairB=%s%s%s",
                    backendUrl,
                    java.net.URLEncoder.encode(selectedPair, "UTF-8"),
                    java.net.URLEncoder.encode(selectedPair2, "UTF-8"),
                    (selectedAccountId != null ? "&idCuenta=" + selectedAccountId : ""),
                    dateParams);

            String responseStr = restTemplate.getForObject(url, String.class);
            if (responseStr != null && !responseStr.isEmpty()) {
                JsonNode root = mapper.readTree(responseStr);
                
                if (root.has("summary")) {
                    JsonNode sumNode = root.get("summary");
                    RealTradesSummaryDto s = new RealTradesSummaryDto();
                    if (sumNode.has("totalTrades")) s.setTotalTrades(sumNode.get("totalTrades").asInt());
                    if (sumNode.has("openTrades")) s.setOpenTrades(sumNode.get("openTrades").asInt());
                    if (sumNode.has("closedTrades")) s.setClosedTrades(sumNode.get("closedTrades").asInt());
                    if (sumNode.has("winningTrades")) s.setWinningTrades(sumNode.get("winningTrades").asInt());
                    if (sumNode.has("losingTrades")) s.setLosingTrades(sumNode.get("losingTrades").asInt());
                    if (sumNode.has("winRate")) s.setWinRate(sumNode.get("winRate").asDouble());
                    if (sumNode.has("profitFactor")) s.setProfitFactor(sumNode.get("profitFactor").asDouble());
                    if (sumNode.has("totalPnl")) s.setTotalPnl(sumNode.get("totalPnl").asDouble());
                    if (sumNode.has("totalCommission")) s.setTotalCommission(sumNode.get("totalCommission").asDouble());
                    if (sumNode.has("netProfit")) s.setNetProfit(sumNode.get("netProfit").asDouble());
                    if (sumNode.has("totalReturnPct")) s.setTotalReturnPct(sumNode.get("totalReturnPct").asDouble());
                    if (sumNode.has("initialCapital")) s.setInitialCapital(sumNode.get("initialCapital").asDouble());
                    if (sumNode.has("currentCapital")) s.setCurrentCapital(sumNode.get("currentCapital").asDouble());
                    if (sumNode.has("totalMarginUsed")) s.setTotalMarginUsed(sumNode.get("totalMarginUsed").asDouble());
                    if (sumNode.has("accountName")) s.setAccountName(sumNode.get("accountName").asText());
                    if (sumNode.has("totalCycles")) s.setTotalCycles(sumNode.get("totalCycles").asInt());
                    if (sumNode.has("startDate")) s.setStartDate(sumNode.get("startDate").asText());
                    if (sumNode.has("endDate")) s.setEndDate(sumNode.get("endDate").asText());
                    if (sumNode.has("totalDays")) s.setTotalDays(sumNode.get("totalDays").asInt());
                    if (sumNode.has("ratioTimeframe")) s.setRatioTimeframe(sumNode.get("ratioTimeframe").asText());
                    if (sumNode.has("ratioEmaRapida")) s.setRatioEmaRapida(sumNode.get("ratioEmaRapida").asInt());
                    if (sumNode.has("ratioEmaLenta")) s.setRatioEmaLenta(sumNode.get("ratioEmaLenta").asInt());
                    if (sumNode.has("ratioOperar")) s.setRatioOperar(sumNode.get("ratioOperar").asBoolean());
                    if (sumNode.has("avgCycleHours")) s.setAvgCycleHours(sumNode.get("avgCycleHours").asDouble());
                    if (sumNode.has("avgCycleDays")) s.setAvgCycleDays(sumNode.get("avgCycleDays").asDouble());
                    this.realTradesSummary = s;
                }

                List<RealTradeItemDto> rawList = new ArrayList<>();
                if (root.has("trades") && root.get("trades").isArray()) {
                    for (JsonNode tn : root.get("trades")) {
                        RealTradeItemDto item = new RealTradeItemDto();
                        if (tn.has("idTrade")) item.setIdTrade(tn.get("idTrade").asInt());
                        if (tn.has("idCuenta")) item.setIdCuenta(tn.get("idCuenta").asInt());
                        if (tn.has("strategy")) item.setStrategy(tn.get("strategy").asText());
                        if (tn.has("setup")) item.setSetup(tn.get("setup").asText());
                        if (tn.has("symbol")) item.setSymbol(tn.get("symbol").asText());
                        if (tn.has("status")) item.setStatus(tn.get("status").asText());
                        if (tn.has("direction")) item.setDirection(tn.get("direction").asText());
                        if (tn.has("intervalo")) item.setIntervalo(tn.get("intervalo").asText());
                        if (tn.has("size")) item.setSize(tn.get("size").asDouble());
                        if (tn.has("entryPrice") && !tn.get("entryPrice").isNull()) item.setEntryPrice(tn.get("entryPrice").asDouble());
                        if (tn.has("exitPrice") && !tn.get("exitPrice").isNull()) item.setExitPrice(tn.get("exitPrice").asDouble());
                        if (tn.has("currentPrice") && !tn.get("currentPrice").isNull()) item.setCurrentPrice(tn.get("currentPrice").asDouble());
                        if (tn.has("pnl")) item.setPnl(tn.get("pnl").asDouble());
                        if (tn.has("commission")) item.setCommission(tn.get("commission").asDouble());
                        if (tn.has("netPnl")) item.setNetPnl(tn.get("netPnl").asDouble());
                        if (tn.has("marginUsed")) item.setMarginUsed(tn.get("marginUsed").asDouble());
                        if (tn.has("ticketId")) item.setTicketId(tn.get("ticketId").asText());
                        if (tn.has("openTime")) item.setOpenTime(tn.get("openTime").asText());
                        if (tn.has("closeTime")) item.setCloseTime(tn.get("closeTime").asText());
                        if (tn.has("isWin")) item.setWin(tn.get("isWin").asBoolean());
                        if (tn.has("cycleNum")) item.setCycleNum(tn.get("cycleNum").asInt());
                        if (tn.has("isCobertura")) item.setIsCobertura(tn.get("isCobertura").asBoolean());
                        rawList.add(item);
                    }
                }

                // Intercalar subtotales por ciclo preservando orden cronológico (más vieja arriba, más reciente abajo)
                List<RealTradeItemDto> listWithSubtotals = new ArrayList<>();
                Map<Integer, CycleSubtotalDto> subs = new HashMap<>();

                int currentCycleNum = -1;
                List<RealTradeItemDto> cycleAccum = new ArrayList<>();

                for (int i = 0; i < rawList.size(); i++) {
                    RealTradeItemDto item = rawList.get(i);
                    int cn = item.getCycleNum();

                    if (currentCycleNum != -1 && cn != currentCycleNum && !cycleAccum.isEmpty()) {
                        RealTradeItemDto sub = createCycleSubtotalRow(currentCycleNum, cycleAccum, subs);
                        listWithSubtotals.add(sub);
                        cycleAccum.clear();
                    }

                    currentCycleNum = cn;
                    cycleAccum.add(item);
                    listWithSubtotals.add(item);
                }
                if (!cycleAccum.isEmpty()) {
                    RealTradeItemDto sub = createCycleSubtotalRow(currentCycleNum, cycleAccum, subs);
                    listWithSubtotals.add(sub);
                    cycleAccum.clear();
                }

                this.realTradesList = listWithSubtotals;
                this.cycleSubtotals = subs;

                if (root.has("equityCurve")) {
                    this.realTradesEquityCurveJson = mapper.writeValueAsString(root.get("equityCurve"));
                } else {
                    this.realTradesEquityCurveJson = "[]";
                }

                if (root.has("trades") && root.get("trades").isArray()) {
                    this.realTradesJson = mapper.writeValueAsString(root.get("trades"));
                } else {
                    this.realTradesJson = "[]";
                }
            }
        } catch (Exception e) {
            log.error("Error cargando movimientos reales: {}", e.getMessage());
        }
    }

    private RealTradeItemDto createCycleSubtotalRow(int cycleNum, List<RealTradeItemDto> cycleTrades, Map<Integer, CycleSubtotalDto> subs) {
        double totalComm = 0.0;
        double totalNet = 0.0;
        double totalPnl = 0.0;
        double totalSz = 0.0;
        boolean hasOpen = false;

        for (RealTradeItemDto t : cycleTrades) {
            totalComm += t.getCommission();
            totalNet += t.getNetPnl();
            totalPnl += t.getPnl();
            totalSz += t.getSize();
            if (t.isOpen()) {
                hasOpen = true;
            }
        }

        CycleSubtotalDto s = new CycleSubtotalDto();
        s.setCycleNum(cycleNum);
        s.setTotalCommission(totalComm);
        s.setNetPnl(totalNet);
        s.setTotalSize(totalSz);
        s.setOpen(hasOpen);
        s.setTradeCount(cycleTrades.size());
        subs.put(cycleNum, s);

        RealTradeItemDto sub = new RealTradeItemDto();
        sub.setSubtotal(true);
        sub.setCycleNum(cycleNum);
        sub.setTradeCount(cycleTrades.size());
        sub.setSymbol("SUBTOTAL");
        sub.setDirection(hasOpen ? "● EN CURSO" : "CERRADO");
        sub.setStatus(hasOpen ? "OPEN" : "CLOSED");
        sub.setSize(totalSz);
        sub.setCommission(totalComm);
        sub.setNetPnl(totalNet);
        sub.setPnl(totalPnl);
        sub.setOpenTime("Subtotal Ciclo #" + cycleNum + " (" + cycleTrades.size() + " ops)");
        return sub;
    }

    public void loadCrucesEmaAnalysis() {
        if (selectedPair == null || selectedPair.isEmpty() || selectedPair2 == null || selectedPair2.trim().isEmpty()) {
            return;
        }
        try {
            log.info("Ejecutando análisis y backtest de Cruces EMA para {} / {}...", selectedPair, selectedPair2);
            RestTemplate restTemplate = SHARED_REST_TEMPLATE;
            ObjectMapper mapper = SHARED_MAPPER;

            // Regla institucional: el backtest evalúa de hoy hacia 4 meses atrás
            java.util.Date effEndCruces = getEffectiveEndDate();
            java.util.Calendar calBt = java.util.Calendar.getInstance();
            calBt.setTime(effEndCruces != null ? effEndCruces : new java.util.Date());
            calBt.add(java.util.Calendar.MONTH, -4);
            java.util.Date btStartDate = calBt.getTime();
            int btDays = 120;
            String tfNorm = (timeframe != null && !timeframe.trim().isEmpty()) ? timeframe.toLowerCase().trim() : "1h";
            switch (tfNorm) {
                case "1month": case "1m":
                    btDays = 4;
                    break;
                case "1week": case "1w":
                    btDays = 17;
                    break;
                case "1d":
                    btDays = 120;
                    break;
                case "4h":
                    btDays = 720;
                    break;
                case "1h":
                    btDays = 2880;
                    break;
                case "30min": case "30m":
                    btDays = 5760;
                    break;
                case "15min": case "15m":
                    btDays = 11520;
                    break;
                case "5min": case "5m":
                    btDays = 34560;
                    break;
                default:
                    btDays = 120;
                    break;
            }

            boolean isIntradayTf = (timeframe != null && (timeframe.equalsIgnoreCase("1h") || timeframe.equalsIgnoreCase("4h") || timeframe.equalsIgnoreCase("15min") || timeframe.equalsIgnoreCase("30min") || timeframe.equalsIgnoreCase("5min")));
            java.text.SimpleDateFormat sdf = isIntradayTf
                    ? new java.text.SimpleDateFormat("yyyy-MM-dd HH:mm:ss")
                    : new java.text.SimpleDateFormat("yyyy-MM-dd");
            String startStr = sdf.format(btStartDate);
            String endStr = (effEndCruces != null) ? sdf.format(effEndCruces) : "";

            Double curAccCap = getSelectedAccountCapital();
            StringBuilder urlSb = new StringBuilder();
            urlSb.append(backendUrl)
                 .append("/api/v1/cruces-ema/pair-analysis/")
                 .append(java.net.URLEncoder.encode(selectedPair, "UTF-8"))
                 .append("?pairB=").append(java.net.URLEncoder.encode(selectedPair2, "UTF-8"))
                 .append("&timeframe=").append(timeframe)
                 .append("&days=").append(btDays)
                 .append("&start_date=").append(java.net.URLEncoder.encode(startStr, "UTF-8"))
                 .append("&end_date=").append(java.net.URLEncoder.encode(endStr, "UTF-8"))
                 .append("&smaPeriod=").append(smaPeriodParam != null ? smaPeriodParam : 2)
                 .append("&sigmaWindow=").append(emaSlowPeriodParam != null ? emaSlowPeriodParam : 15)
                 .append("&isBacktest=true");

            if (selectedAccountId != null) {
                urlSb.append("&idCuenta=").append(selectedAccountId);
            }
            if (curAccCap != null) {
                urlSb.append("&capital=").append(curAccCap);
            }
            if (getSelectedAccountComision() != null) {
                urlSb.append("&comisionPct=").append(getSelectedAccountComision());
            }
            urlSb.append("&tipoEntrada=").append(tipoEntrada != null ? tipoEntrada : "Selectiva");
            urlSb.append("&cierreDivergencia=").append(Boolean.TRUE.equals(cierreDivergencia));
            urlSb.append("&tipoCierre=").append(tipoCierre != null ? java.net.URLEncoder.encode(tipoCierre, "UTF-8") : "Reactivo");
            urlSb.append("&umbralDiferencia=").append(umbralDiferencia != null ? umbralDiferencia : 0.2);
            urlSb.append("&calibDays=").append(daysBack != null ? daysBack : 180);
            if (startDate != null) {
                urlSb.append("&calibStartDate=").append(java.net.URLEncoder.encode(sdf.format(startDate), "UTF-8"));
            }
            if (selectedUserRatio != null && selectedUserRatio.getCreatedAt() != null) {
                urlSb.append("&calibEndDate=").append(java.net.URLEncoder.encode(selectedUserRatio.getCreatedAt().replace("T", " "), "UTF-8"));
            }
            urlSb.append("&leverage=100.0");

            String url = urlSb.toString();

            String responseStr = restTemplate.getForObject(url, String.class);
            if (responseStr != null && !responseStr.isEmpty()) {
                JsonNode root = mapper.readTree(responseStr);

                if (root.has("timeframe")) this.signalBtTimeframe = root.get("timeframe").asText();
                else this.signalBtTimeframe = this.timeframe;
                if (root.has("days")) this.signalBtDays = root.get("days").asInt();
                else this.signalBtDays = this.daysBack;
                if (root.has("startDate")) this.signalBtStartDate = root.get("startDate").asText();
                if (root.has("endDate")) this.signalBtEndDate = root.get("endDate").asText();
                if (root.has("totalBars")) this.signalBtTotalBars = root.get("totalBars").asInt();
                if (root.has("totalDays")) this.signalBtTotalDays = root.get("totalDays").asInt();
                if (root.has("totalCycles")) this.signalBtTotalCycles = root.get("totalCycles").asInt();
                if (root.has("avgCycleHours")) this.signalBtAvgCycleHours = root.get("avgCycleHours").asDouble();
                if (root.has("avgCycleDays")) this.signalBtAvgCycleDays = root.get("avgCycleDays").asDouble();
                if (root.has("emaRapida")) this.signalBtEmaRapida = root.get("emaRapida").asInt();
                else this.signalBtEmaRapida = (this.smaPeriodParam != null ? this.smaPeriodParam : 2);
                this.signalBtOperar = (this.operar != null ? this.operar : false);
                if (root.has("fixedMinA") && !root.get("fixedMinA").isNull()) this.signalBtFixedMinA = root.get("fixedMinA").asDouble();
                else this.signalBtFixedMinA = null;
                if (root.has("fixedMaxA") && !root.get("fixedMaxA").isNull()) this.signalBtFixedMaxA = root.get("fixedMaxA").asDouble();
                else this.signalBtFixedMaxA = null;
                if (root.has("fixedMinB") && !root.get("fixedMinB").isNull()) this.signalBtFixedMinB = root.get("fixedMinB").asDouble();
                else this.signalBtFixedMinB = null;
                if (root.has("fixedMaxB") && !root.get("fixedMaxB").isNull()) this.signalBtFixedMaxB = root.get("fixedMaxB").asDouble();
                else this.signalBtFixedMaxB = null;
                if (root.has("calibStartDate") && !root.get("calibStartDate").isNull()) this.signalBtCalibStartDate = root.get("calibStartDate").asText();
                else this.signalBtCalibStartDate = null;
                if (root.has("calibEndDate") && !root.get("calibEndDate").isNull()) this.signalBtCalibEndDate = root.get("calibEndDate").asText();
                else this.signalBtCalibEndDate = null;

                if (root.has("signalBacktest")) {
                    JsonNode sbNode = root.get("signalBacktest");
                    
                    // 1. Triángulos Solos
                    if (sbNode.has("trianglesOnly")) {
                        JsonNode toNode = sbNode.get("trianglesOnly");
                        SignalBacktestMetricsDto toDto = new SignalBacktestMetricsDto();
                        if (toNode.has("mode")) toDto.setMode(toNode.get("mode").asText());
                        if (toNode.has("modeLabel")) toDto.setModeLabel(toNode.get("modeLabel").asText());
                        if (toNode.has("totalTrades")) toDto.setTotalTrades(toNode.get("totalTrades").asInt());
                        if (toNode.has("winningTrades")) toDto.setWinningTrades(toNode.get("winningTrades").asInt());
                        if (toNode.has("losingTrades")) toDto.setLosingTrades(toNode.get("losingTrades").asInt());
                        if (toNode.has("winRate")) toDto.setWinRate(toNode.get("winRate").asDouble());
                        if (toNode.has("profitFactor")) toDto.setProfitFactor(toNode.get("profitFactor").asDouble());
                        if (toNode.has("sharpeRatio")) toDto.setSharpeRatio(toNode.get("sharpeRatio").asDouble());
                        if (toNode.has("maxDrawdown")) toDto.setMaxDrawdown(toNode.get("maxDrawdown").asDouble());
                        if (toNode.has("totalReturnPct")) toDto.setTotalReturnPct(toNode.get("totalReturnPct").asDouble());
                        if (toNode.has("netProfit")) toDto.setNetProfit(toNode.get("netProfit").asDouble());
                        if (toNode.has("finalCapital")) toDto.setFinalCapital(toNode.get("finalCapital").asDouble());
                        if (toNode.has("allocationPct")) toDto.setAllocationPct(toNode.get("allocationPct").asDouble());
                        if (toNode.has("avgReturnPerCycle")) toDto.setAvgReturnPerCycle(toNode.get("avgReturnPerCycle").asDouble(0.0));
                        if (toNode.has("avgPnlPerCycle")) toDto.setAvgPnlPerCycle(toNode.get("avgPnlPerCycle").asDouble(0.0));
                        if (toNode.has("avgEntriesPerCycle")) toDto.setAvgEntriesPerCycle(toNode.get("avgEntriesPerCycle").asDouble(0.0));
                        if (toNode.has("totalCycles")) toDto.setTotalCycles(toNode.get("totalCycles").asInt(0));
                        if (toNode.has("avgCapitalRequiredPerCycle")) toDto.setAvgCapitalRequiredPerCycle(toNode.get("avgCapitalRequiredPerCycle").asDouble(0.0));
                        if (toNode.has("avgPeakMarginPerCycle")) toDto.setAvgPeakMarginPerCycle(toNode.get("avgPeakMarginPerCycle").asDouble(0.0));
                        if (toNode.has("avgAdverseFloatPerCycle")) toDto.setAvgAdverseFloatPerCycle(toNode.get("avgAdverseFloatPerCycle").asDouble(0.0));
                        if (toNode.has("marginCappedCycles")) toDto.setMarginCappedCycles(toNode.get("marginCappedCycles").asInt(0));
                        if (toNode.has("totalStoppedEntries")) toDto.setTotalStoppedEntries(toNode.get("totalStoppedEntries").asInt(0));
                        if (toNode.has("totalCommission")) toDto.setTotalCommission(toNode.get("totalCommission").asDouble(0.0));
                        this.signalBtTrianglesMetrics = toDto;

                        List<SignalTradeDto> toTrades = new ArrayList<>();
                        if (toNode.has("trades") && toNode.get("trades").isArray()) {
                            for (JsonNode t : toNode.get("trades")) {
                                SignalTradeDto st = new SignalTradeDto();
                                if (t.has("tradeNum")) st.setTradeNum(t.get("tradeNum").asInt());
                                if (t.has("signalType")) st.setSignalType(t.get("signalType").asText());
                                if (t.has("direction")) st.setDirection(t.get("direction").asText());
                                if (t.has("allocatedCapital")) st.setAllocatedCapital(t.get("allocatedCapital").asDouble());
                                if (t.has("entryDate")) {
                                    String ed = t.get("entryDate").asText();
                                    if (ed != null) {
                                        if (ed.startsWith("Entradas: ")) {
                                            ed = ed.substring("Entradas: ".length());
                                        }
                                        if (ed.length() >= 10 && ed.contains(" ") && !ed.contains(" a ")) {
                                            ed = ed.substring(0, 10);
                                        }
                                    }
                                    st.setEntryDate(ed);
                                }
                                if (t.has("exitDate")) {
                                    String xd = t.get("exitDate").asText();
                                    if (xd != null && xd.length() >= 10 && xd.contains(" ")) {
                                        xd = xd.substring(0, 10);
                                    }
                                    st.setExitDate(xd);
                                }
                                if (t.has("entryPriceA")) st.setEntryPriceA(t.get("entryPriceA").asDouble());
                                if (t.has("exitPriceA")) st.setExitPriceA(t.get("exitPriceA").asDouble());
                                if (t.has("entryPriceB")) st.setEntryPriceB(t.get("entryPriceB").asDouble());
                                if (t.has("exitPriceB")) st.setExitPriceB(t.get("exitPriceB").asDouble());
                                if (t.has("durationBars")) st.setDurationBars(t.get("durationBars").asInt());
                                if (t.has("returnPct")) st.setReturnPct(t.get("returnPct").asDouble());
                                if (t.has("pnl")) st.setPnl(t.get("pnl").asDouble());
                                if (t.has("exitReason")) st.setExitReason(t.get("exitReason").asText());
                                if (t.has("isWin")) st.setIsWin(t.get("isWin").asBoolean());
                                if (t.has("cycleNum")) st.setCycleNum(t.get("cycleNum").asInt());
                                if (t.has("cycleTotalTrades")) st.setCycleTotalTrades(t.get("cycleTotalTrades").asInt());
                                if (t.has("cycleTotalInvested")) st.setCycleTotalInvested(t.get("cycleTotalInvested").asDouble());
                                if (t.has("cycleTotalPnl")) st.setCycleTotalPnl(t.get("cycleTotalPnl").asDouble());
                                if (t.has("cycleAvgReturnPct")) st.setCycleAvgReturnPct(t.get("cycleAvgReturnPct").asDouble());
                                if (t.has("isSubtotal")) st.setIsSubtotal(t.get("isSubtotal").asBoolean());
                                if (t.has("multA") && !t.get("multA").isNull()) st.setMultA(t.get("multA").asInt());
                                if (t.has("multB") && !t.get("multB").isNull()) st.setMultB(t.get("multB").asInt());
                                if (t.has("unitsA") && !t.get("unitsA").isNull()) st.setUnitsA(t.get("unitsA").asInt());
                                if (t.has("unitsB") && !t.get("unitsB").isNull()) st.setUnitsB(t.get("unitsB").asInt());
                                if (t.has("pipsA") && !t.get("pipsA").isNull()) st.setPipsA(t.get("pipsA").asDouble());
                                if (t.has("pipsB") && !t.get("pipsB").isNull()) st.setPipsB(t.get("pipsB").asDouble());
                                if (t.has("pnlA") && !t.get("pnlA").isNull()) st.setPnlA(t.get("pnlA").asDouble());
                                if (t.has("pnlB") && !t.get("pnlB").isNull()) st.setPnlB(t.get("pnlB").asDouble());
                                if (t.has("marginA") && !t.get("marginA").isNull()) st.setMarginA(t.get("marginA").asDouble());
                                if (t.has("marginB") && !t.get("marginB").isNull()) st.setMarginB(t.get("marginB").asDouble());
                                if (t.has("availableCapital") && !t.get("availableCapital").isNull()) st.setAvailableCapital(t.get("availableCapital").asDouble());
                                if (t.has("accumCapital") && !t.get("accumCapital").isNull()) st.setAccumCapital(t.get("accumCapital").asDouble());
                                if (t.has("isOpen")) st.setIsOpen(t.get("isOpen").asBoolean());
                                if (t.has("isMarginCapped") && !t.get("isMarginCapped").isNull()) st.setIsMarginCapped(t.get("isMarginCapped").asBoolean(false));
                                if (t.has("stoppedEntriesCount") && !t.get("stoppedEntriesCount").isNull()) st.setStoppedEntriesCount(t.get("stoppedEntriesCount").asInt(0));
                                if (t.has("peakCapitalRequired") && !t.get("peakCapitalRequired").isNull()) st.setPeakCapitalRequired(t.get("peakCapitalRequired").asDouble(0.0));
                                if (t.has("peakMargin") && !t.get("peakMargin").isNull()) st.setPeakMargin(t.get("peakMargin").asDouble(0.0));
                                if (t.has("maxAdverseFloat") && !t.get("maxAdverseFloat").isNull()) st.setMaxAdverseFloat(t.get("maxAdverseFloat").asDouble(0.0));
                                if (t.has("marginAccountPct") && !t.get("marginAccountPct").isNull()) st.setMarginAccountPct(t.get("marginAccountPct").asDouble(0.0));
                                if (t.has("marginIndicator") && !t.get("marginIndicator").isNull()) st.setMarginIndicator(t.get("marginIndicator").asDouble(0.0));
                                if (t.has("isSkipped") && !t.get("isSkipped").isNull()) st.setIsSkipped(t.get("isSkipped").asBoolean(false));
                                if (t.has("commission") && !t.get("commission").isNull()) st.setCommission(t.get("commission").asDouble(0.0));
                                toTrades.add(st);
                            }
                        }
                        this.signalBtTrianglesTrades = toTrades;
                    }

                    // 2. Combinado (Triángulos + Cuadros)
                    if (sbNode.has("combined")) {
                        JsonNode cbNode = sbNode.get("combined");
                        SignalBacktestMetricsDto cbDto = new SignalBacktestMetricsDto();
                        if (cbNode.has("mode")) cbDto.setMode(cbNode.get("mode").asText());
                        if (cbNode.has("modeLabel")) cbDto.setModeLabel(cbNode.get("modeLabel").asText());
                        if (cbNode.has("totalTrades")) cbDto.setTotalTrades(cbNode.get("totalTrades").asInt());
                        if (cbNode.has("winningTrades")) cbDto.setWinningTrades(cbNode.get("winningTrades").asInt());
                        if (cbNode.has("losingTrades")) cbDto.setLosingTrades(cbNode.get("losingTrades").asInt());
                        if (cbNode.has("winRate")) cbDto.setWinRate(cbNode.get("winRate").asDouble());
                        if (cbNode.has("profitFactor")) cbDto.setProfitFactor(cbNode.get("profitFactor").asDouble());
                        if (cbNode.has("sharpeRatio")) cbDto.setSharpeRatio(cbNode.get("sharpeRatio").asDouble());
                        if (cbNode.has("maxDrawdown")) cbDto.setMaxDrawdown(cbNode.get("maxDrawdown").asDouble());
                        if (cbNode.has("totalReturnPct")) cbDto.setTotalReturnPct(cbNode.get("totalReturnPct").asDouble());
                        if (cbNode.has("netProfit")) cbDto.setNetProfit(cbNode.get("netProfit").asDouble());
                        if (cbNode.has("finalCapital")) cbDto.setFinalCapital(cbNode.get("finalCapital").asDouble());
                        if (cbNode.has("allocationPct")) cbDto.setAllocationPct(cbNode.get("allocationPct").asDouble());
                        if (cbNode.has("avgReturnPerCycle")) cbDto.setAvgReturnPerCycle(cbNode.get("avgReturnPerCycle").asDouble(0.0));
                        if (cbNode.has("avgPnlPerCycle")) cbDto.setAvgPnlPerCycle(cbNode.get("avgPnlPerCycle").asDouble(0.0));
                        if (cbNode.has("avgEntriesPerCycle")) cbDto.setAvgEntriesPerCycle(cbNode.get("avgEntriesPerCycle").asDouble(0.0));
                        if (cbNode.has("totalCycles")) cbDto.setTotalCycles(cbNode.get("totalCycles").asInt(0));
                        if (cbNode.has("avgCapitalRequiredPerCycle")) cbDto.setAvgCapitalRequiredPerCycle(cbNode.get("avgCapitalRequiredPerCycle").asDouble(0.0));
                        if (cbNode.has("avgPeakMarginPerCycle")) cbDto.setAvgPeakMarginPerCycle(cbNode.get("avgPeakMarginPerCycle").asDouble(0.0));
                        if (cbNode.has("avgAdverseFloatPerCycle")) cbDto.setAvgAdverseFloatPerCycle(cbNode.get("avgAdverseFloatPerCycle").asDouble(0.0));
                        if (cbNode.has("marginCappedCycles")) cbDto.setMarginCappedCycles(cbNode.get("marginCappedCycles").asInt(0));
                        if (cbNode.has("totalStoppedEntries")) cbDto.setTotalStoppedEntries(cbNode.get("totalStoppedEntries").asInt(0));
                        if (cbNode.has("totalCommission")) cbDto.setTotalCommission(cbNode.get("totalCommission").asDouble(0.0));
                        this.signalBtCombinedMetrics = cbDto;

                        List<SignalTradeDto> cbTrades = new ArrayList<>();
                        if (cbNode.has("trades") && cbNode.get("trades").isArray()) {
                            for (JsonNode t : cbNode.get("trades")) {
                                SignalTradeDto st = new SignalTradeDto();
                                if (t.has("tradeNum")) st.setTradeNum(t.get("tradeNum").asInt());
                                if (t.has("signalType")) st.setSignalType(t.get("signalType").asText());
                                if (t.has("direction")) st.setDirection(t.get("direction").asText());
                                if (t.has("allocatedCapital")) st.setAllocatedCapital(t.get("allocatedCapital").asDouble());
                                if (t.has("entryDate")) {
                                    String ed = t.get("entryDate").asText();
                                    if (ed != null) {
                                        if (ed.startsWith("Entradas: ")) {
                                            ed = ed.substring("Entradas: ".length());
                                        }
                                        if (ed.length() >= 10 && ed.contains(" ") && !ed.contains(" a ")) {
                                            ed = ed.substring(0, 10);
                                        }
                                    }
                                    st.setEntryDate(ed);
                                }
                                if (t.has("exitDate")) {
                                    String xd = t.get("exitDate").asText();
                                    if (xd != null && xd.length() >= 10 && xd.contains(" ")) {
                                        xd = xd.substring(0, 10);
                                    }
                                    st.setExitDate(xd);
                                }
                                if (t.has("entryPriceA")) st.setEntryPriceA(t.get("entryPriceA").asDouble());
                                if (t.has("exitPriceA")) st.setExitPriceA(t.get("exitPriceA").asDouble());
                                if (t.has("entryPriceB")) st.setEntryPriceB(t.get("entryPriceB").asDouble());
                                if (t.has("exitPriceB")) st.setExitPriceB(t.get("exitPriceB").asDouble());
                                if (t.has("durationBars")) st.setDurationBars(t.get("durationBars").asInt());
                                if (t.has("returnPct")) st.setReturnPct(t.get("returnPct").asDouble());
                                if (t.has("pnl")) st.setPnl(t.get("pnl").asDouble());
                                if (t.has("exitReason")) st.setExitReason(t.get("exitReason").asText());
                                if (t.has("isWin")) st.setIsWin(t.get("isWin").asBoolean());
                                if (t.has("cycleNum")) st.setCycleNum(t.get("cycleNum").asInt());
                                if (t.has("cycleTotalTrades")) st.setCycleTotalTrades(t.get("cycleTotalTrades").asInt());
                                if (t.has("cycleTotalInvested")) st.setCycleTotalInvested(t.get("cycleTotalInvested").asDouble());
                                if (t.has("cycleTotalPnl")) st.setCycleTotalPnl(t.get("cycleTotalPnl").asDouble());
                                if (t.has("cycleAvgReturnPct")) st.setCycleAvgReturnPct(t.get("cycleAvgReturnPct").asDouble());
                                if (t.has("isSubtotal")) st.setIsSubtotal(t.get("isSubtotal").asBoolean());
                                if (t.has("multA") && !t.get("multA").isNull()) st.setMultA(t.get("multA").asInt());
                                if (t.has("multB") && !t.get("multB").isNull()) st.setMultB(t.get("multB").asInt());
                                if (t.has("unitsA") && !t.get("unitsA").isNull()) st.setUnitsA(t.get("unitsA").asInt());
                                if (t.has("unitsB") && !t.get("unitsB").isNull()) st.setUnitsB(t.get("unitsB").asInt());
                                if (t.has("pipsA") && !t.get("pipsA").isNull()) st.setPipsA(t.get("pipsA").asDouble());
                                if (t.has("pipsB") && !t.get("pipsB").isNull()) st.setPipsB(t.get("pipsB").asDouble());
                                if (t.has("pnlA") && !t.get("pnlA").isNull()) st.setPnlA(t.get("pnlA").asDouble());
                                if (t.has("pnlB") && !t.get("pnlB").isNull()) st.setPnlB(t.get("pnlB").asDouble());
                                if (t.has("marginA") && !t.get("marginA").isNull()) st.setMarginA(t.get("marginA").asDouble());
                                if (t.has("marginB") && !t.get("marginB").isNull()) st.setMarginB(t.get("marginB").asDouble());
                                if (t.has("availableCapital") && !t.get("availableCapital").isNull()) st.setAvailableCapital(t.get("availableCapital").asDouble());
                                if (t.has("accumCapital") && !t.get("accumCapital").isNull()) st.setAccumCapital(t.get("accumCapital").asDouble());
                                if (t.has("isOpen")) st.setIsOpen(t.get("isOpen").asBoolean());
                                if (t.has("isMarginCapped") && !t.get("isMarginCapped").isNull()) st.setIsMarginCapped(t.get("isMarginCapped").asBoolean(false));
                                if (t.has("stoppedEntriesCount") && !t.get("stoppedEntriesCount").isNull()) st.setStoppedEntriesCount(t.get("stoppedEntriesCount").asInt(0));
                                if (t.has("peakCapitalRequired") && !t.get("peakCapitalRequired").isNull()) st.setPeakCapitalRequired(t.get("peakCapitalRequired").asDouble(0.0));
                                if (t.has("peakMargin") && !t.get("peakMargin").isNull()) st.setPeakMargin(t.get("peakMargin").asDouble(0.0));
                                if (t.has("maxAdverseFloat") && !t.get("maxAdverseFloat").isNull()) st.setMaxAdverseFloat(t.get("maxAdverseFloat").asDouble(0.0));
                                if (t.has("marginAccountPct") && !t.get("marginAccountPct").isNull()) st.setMarginAccountPct(t.get("marginAccountPct").asDouble(0.0));
                                if (t.has("marginIndicator") && !t.get("marginIndicator").isNull()) st.setMarginIndicator(t.get("marginIndicator").asDouble(0.0));
                                if (t.has("isSkipped") && !t.get("isSkipped").isNull()) st.setIsSkipped(t.get("isSkipped").asBoolean(false));
                                if (t.has("commission") && !t.get("commission").isNull()) st.setCommission(t.get("commission").asDouble(0.0));
                                cbTrades.add(st);
                            }
                        }
                        this.signalBtCombinedTrades = cbTrades;

                        if (cbNode.has("startDate") && (this.signalBtStartDate == null || "-".equals(this.signalBtStartDate))) {
                            this.signalBtStartDate = cbNode.get("startDate").asText();
                        }
                        if (cbNode.has("endDate") && (this.signalBtEndDate == null || "-".equals(this.signalBtEndDate))) {
                            this.signalBtEndDate = cbNode.get("endDate").asText();
                        }
                        if (cbNode.has("totalBars") && (this.signalBtTotalBars == null || this.signalBtTotalBars == 0)) {
                            this.signalBtTotalBars = cbNode.get("totalBars").asInt();
                        }
                        if (cbNode.has("totalDays") && (this.signalBtTotalDays == null || this.signalBtTotalDays == 0)) {
                            this.signalBtTotalDays = cbNode.get("totalDays").asInt();
                        }
                        if (cbNode.has("totalCycles") && (this.signalBtTotalCycles == null || this.signalBtTotalCycles == 0)) {
                            this.signalBtTotalCycles = cbNode.get("totalCycles").asInt();
                        }
                        if (cbNode.has("avgCycleHours") && (this.signalBtAvgCycleHours == null || this.signalBtAvgCycleHours == 0.0)) {
                            this.signalBtAvgCycleHours = cbNode.get("avgCycleHours").asDouble();
                        }
                        if (cbNode.has("avgCycleDays") && (this.signalBtAvgCycleDays == null || this.signalBtAvgCycleDays == 0.0)) {
                            this.signalBtAvgCycleDays = cbNode.get("avgCycleDays").asDouble();
                        }

                        if ((this.signalBtTotalCycles == null || this.signalBtTotalCycles == 0) && this.signalBtCombinedTrades != null && !this.signalBtCombinedTrades.isEmpty()) {
                            int maxCycle = 0;
                            for (SignalTradeDto st : this.signalBtCombinedTrades) {
                                if (st.getCycleNum() != null && st.getCycleNum() > maxCycle) {
                                    maxCycle = st.getCycleNum();
                                }
                            }
                            this.signalBtTotalCycles = maxCycle;
                            if (this.signalBtTotalCycles > 0 && this.signalBtTotalDays != null && this.signalBtTotalDays > 0) {
                                this.signalBtAvgCycleDays = Math.round(((double) this.signalBtTotalDays / this.signalBtTotalCycles) * 10.0) / 10.0;
                                this.signalBtAvgCycleHours = Math.round((((double) this.signalBtTotalDays * 24.0) / this.signalBtTotalCycles) * 10.0) / 10.0;
                            }
                        }
                    }

                    // Establecer lista activa según selección
                    if ("TRIANGLES".equals(this.signalBtStrategySelected)) {
                        this.signalBtTradesList = this.signalBtTrianglesTrades;
                    } else {
                        this.signalBtTradesList = this.signalBtCombinedTrades;
                    }

                    // Curva comparativa de equidad
                    this.signalBtComparisonCurveJson = sbNode.toString();
                    if (this.signalBtTradesList != null && !this.signalBtTradesList.isEmpty()) {
                        this.signalBtTradesJson = mapper.writeValueAsString(this.signalBtTradesList);
                    } else {
                        this.signalBtTradesJson = "[]";
                    }
                }

                if (root.has("history")) {
                    this.signalBtHistoryJson = mapper.writeValueAsString(root.get("history"));
                } else {
                    this.signalBtHistoryJson = "[]";
                }
                log.info("Análisis de Cruces EMA cargado exitosamente.");
            }
        } catch (Exception e) {
            log.error("Error al cargar análisis cuantitativo: {}", e.getMessage());
            this.crucesEmaLoaded = false;
        }
    }

    public void analyzePair() {
        if (endDate == null) {
            endDate = new java.util.Date();
        }
        if (timeframe == null) {
            timeframe = "1h";
        }
        if (selectedPair == null || selectedPair.isEmpty()) {
            analysisResult = "Por favor, seleccione un par válido.";
            return;
        }
        if (selectedPair2 == null || selectedPair2.trim().isEmpty()) {
            analysisResult = "Por favor, seleccione un denominador compatible (Par B).";
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_WARN,
                    "Selección Incompleta", "Por favor seleccione un denominador compatible (Par B)."));
            return;
        }

        try {
            log.info("Analizando ratio sintético: {} / {} con calibración en RAM...", selectedPair, selectedPair2);
            RestTemplate restTemplate = SHARED_REST_TEMPLATE;
            ObjectMapper mapper = SHARED_MAPPER;

            if (this.startDate == null) {
                calculateStartDateFromPeriods();
            }

            java.text.SimpleDateFormat sdf = (timeframe != null && (timeframe.contains("h") || timeframe.contains("min") || timeframe.contains("m")))
                    ? new java.text.SimpleDateFormat("yyyy-MM-dd HH:mm:ss")
                    : new java.text.SimpleDateFormat("yyyy-MM-dd");
            String startStr = (startDate != null) ? sdf.format(startDate) : "";
            java.util.Date effEndAnalyze = getEffectiveEndDate();
            String endStr = (effEndAnalyze != null) ? sdf.format(effEndAnalyze) : "";

            // Construir URL para el endpoint de ratio de 2 pares respetando la cuenta seleccionada
            String url = String.format(
                    "%s/api/v1/ratio/%s?pairB=%s&amplitude=%f&freq=%f&phase=%f&offset=%f&r=%f&tYears=%f&sigmaWindow=%d&smaPeriod=%d&emaSlowPeriod=%d&histogramBins=%d&tf=%s&days=%d&start_date=%s&end_date=%s"
                    + (selectedAccountId != null ? "&idCuenta=" + selectedAccountId : ""),
                    backendUrl,
                    java.net.URLEncoder.encode(selectedPair, "UTF-8"),
                    java.net.URLEncoder.encode(selectedPair2, "UTF-8"),
                    amplitude, freq, phase, offset, r, tYears, sigmaWindow, smaPeriodParam, emaSlowPeriodParam, histogramBins, timeframe, (daysBack != null ? daysBack : 180),
                    startStr, endStr);

            log.info("Llamando a FastAPI (ratio 2 pares): {}", url);
            String responseStr = restTemplate.getForObject(url, String.class);
            if (responseStr == null || responseStr.isEmpty()) {
                responseStr = "{\"success\": false, \"error\": \"Respuesta nula del servidor.\"}";
            }

            JsonNode rootNode = mapper.readTree(responseStr);
            if (rootNode.has("success") && rootNode.get("success").asBoolean()) {
                JsonNode latestNode = rootNode.get("latest");

                // Mapear KPIs de salida (el 'price' aquí es el ratio sintético A/B)
                this.currentPrice = latestNode.get("currentPrice").asDouble();
                this.syntheticRatioLatest = this.currentPrice; // alias semántico
                this.logReturnLatest = latestNode.get("logReturnLatest").asDouble();
                this.vol7DAnnualized = latestNode.get("vol7DAnnualized").asDouble();
                this.vol60DAnnualized = latestNode.get("vol60DAnnualized").asDouble();
                this.strikeAvg20 = latestNode.get("strikeAvg20").asDouble();
                this.cicloStLatest = latestNode.get("cicloStLatest").asDouble();
                this.bsCallLatest = latestNode.get("bsCallLatest").asDouble();
                this.bsPutLatest = latestNode.get("bsPutLatest").asDouble();
                if (latestNode.has("macdLineLatest")) {
                    this.macdLineLatest = latestNode.get("macdLineLatest").asDouble();
                    this.macdSignalLatest = latestNode.get("macdSignalLatest").asDouble();
                    this.macdHistLatest = latestNode.get("macdHistLatest").asDouble();
                }

                // Label del ratio activo que viene desde el backend
                if (rootNode.has("ratioLabel")) {
                    this.ratioLabel = rootNode.get("ratioLabel").asText();
                } else {
                    this.ratioLabel = selectedPair + " / " + selectedPair2;
                }

                if (rootNode.has("arbitrageSignal")) {
                    this.arbitrageSignal = rootNode.get("arbitrageSignal").asText();
                    this.arbitrageType = rootNode.get("arbitrageType").asText();
                }

                // Guardar límites estáticos de calibración para la normalización en pantalla
                if (rootNode.has("fixedMinA") && !rootNode.get("fixedMinA").isNull()) {
                    this.signalBtFixedMinA = rootNode.get("fixedMinA").asDouble();
                }
                if (rootNode.has("fixedMaxA") && !rootNode.get("fixedMaxA").isNull()) {
                    this.signalBtFixedMaxA = rootNode.get("fixedMaxA").asDouble();
                }
                if (rootNode.has("fixedMinB") && !rootNode.get("fixedMinB").isNull()) {
                    this.signalBtFixedMinB = rootNode.get("fixedMinB").asDouble();
                }
                if (rootNode.has("fixedMaxB") && !rootNode.get("fixedMaxB").isNull()) {
                    this.signalBtFixedMaxB = rootNode.get("fixedMaxB").asDouble();
                }
                if (rootNode.has("createdAt") && !rootNode.get("createdAt").isNull()) {
                    String ca = rootNode.get("createdAt").asText();
                    if (ca != null && !ca.trim().isEmpty()) {
                        this.ratioCreatedAt = ca.replace("T", " ").trim();
                    }
                }

                // Obtener historial de velas serializado
                this.historyJson = mapper.writeValueAsString(rootNode.get("history"));

                // --- Procesar Estadísticas de la Campana de Gauss ---
                if (rootNode.has("stats")) {
                    JsonNode statsNode = rootNode.get("stats");
                    this.zScoreA = statsNode.has("zA") ? statsNode.get("zA").asDouble() : 0.0;
                    this.zScoreB = statsNode.has("zB") ? statsNode.get("zB").asDouble() : 0.0;
                    this.zScoreDiff = statsNode.has("zDiff") ? statsNode.get("zDiff").asDouble() : 0.0;
                    
                    // Omitido para optimizar rendimiento al estar oculta la pestaña de Distribución Estadística
                    // createGaussianModel(statsNode.get("bellCurve"));
                    // if (statsNode.has("histogram")) {
                    //     createHistogramModel(statsNode.get("histogram"));
                    // }
                }

                // Omitido para optimizar rendimiento al estar oculta la pestaña de Indicador iMACD
                // if (rootNode.has("history")) {
                //     createMacdModel(rootNode.get("history"));
                // }

                analysisResult = "";
                this.crucesEmaLoaded = false;
                this.realTradesLoaded = false;
                if (this.activeMainTabIndex == 2) {
                    loadCrucesEmaAnalysis();
                    this.crucesEmaLoaded = true;
                } else if (this.activeMainTabIndex == 3) {
                    loadRealTradesMovimientos();
                    this.realTradesLoaded = true;
                }
            } else {
                String errorMsg = rootNode.has("error") ? rootNode.get("error").asText() : "Error desconocido";
                analysisResult = "Fallo en motor de correlación: " + errorMsg;
                javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                        new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_ERROR,
                                "Error de Procesamiento", errorMsg));
            }
            
            // --- Análisis conductual deshabilitado

        } catch (Exception e) {
            log.error("Error al calibrar con el backend holográfico", e);
            analysisResult = "Error conectando al engine de Python: " + e.getMessage();
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_ERROR,
                            "Error de Conexión", e.getMessage()));
        }
    }

    public void optimizeCalibration() {
        if (selectedPair == null || selectedPair.isEmpty()) {
            analysisResult = "Por favor, seleccione un par válido.";
            return;
        }
        if (selectedPair2 == null || selectedPair2.trim().isEmpty()) {
            analysisResult = "Por favor, seleccione un denominador compatible (Par B) para optimizar.";
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_WARN,
                    "Selección Incompleta", "Por favor seleccione un denominador compatible (Par B) para optimizar."));
            return;
        }

        try {
            log.info("Optimizando parámetros del ciclo de ratio sintético: {} / {}...", selectedPair, selectedPair2);
            RestTemplate restTemplate = SHARED_REST_TEMPLATE;
            ObjectMapper mapper = SHARED_MAPPER;

            calculateStartDateFromPeriods();

            java.text.SimpleDateFormat sdf = (timeframe != null && (timeframe.contains("h") || timeframe.contains("min") || timeframe.contains("m")))
                    ? new java.text.SimpleDateFormat("yyyy-MM-dd HH:mm:ss")
                    : new java.text.SimpleDateFormat("yyyy-MM-dd");
            String startStr = (startDate != null) ? sdf.format(startDate) : "";
            java.util.Date effEndOpt = getEffectiveEndDate();
            String endStr = (effEndOpt != null) ? sdf.format(effEndOpt) : "";

            String url = String.format(
                    "%s/api/v1/optimize/ratio/%s?pairB=%s&tf=%s&start_date=%s&end_date=%s",
                    backendUrl,
                    java.net.URLEncoder.encode(selectedPair, "UTF-8"),
                    java.net.URLEncoder.encode(selectedPair2, "UTF-8"),
                    timeframe, startStr, endStr);

            log.info("Llamando a FastAPI para optimización: {}", url);
            String responseStr = restTemplate.getForObject(url, String.class);
            if (responseStr == null || responseStr.isEmpty()) {
                responseStr = "{\"success\": false, \"error\": \"Respuesta nula del servidor.\"}";
            }

            JsonNode rootNode = mapper.readTree(responseStr);
            if (rootNode.has("success") && rootNode.get("success").asBoolean()) {
                this.amplitude = rootNode.get("amplitude").asDouble();
                this.freq = rootNode.get("freq").asDouble();
                this.phase = rootNode.get("phase").asDouble();
                this.offset = rootNode.get("offset").asDouble();

                log.info("Parámetros optimizados aplicados: Amp={}, Freq={}, Phase={}, Offset={}",
                        amplitude, freq, phase, offset);

                // Recalcular análisis con los parámetros optimizados
                analyzePair();
                
                javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                        new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_INFO,
                                "Optimización Exitosa", "Calibración óptima de ciclo calculada y aplicada."));
            } else {
                String errorMsg = rootNode.has("error") ? rootNode.get("error").asText() : "Error desconocido";
                analysisResult = "Fallo en optimización: " + errorMsg;
                javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                        new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_ERROR,
                                "Fallo de Optimización", errorMsg));
            }
        } catch (Exception e) {
            log.error("Error al optimizar la calibración con el backend", e);
            analysisResult = "Error conectando al engine de optimización de Python: " + e.getMessage();
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_ERROR,
                            "Error de Conexión", e.getMessage()));
        }
    }

    public void guardarRatio() {
        if (isReadOnly()) {
            log.warn("⚠️ Intento de guardar ratio bloqueado: Modo solo lectura para otro usuario.");
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_WARN,
                            "Modo Solo Lectura", "No puedes modificar ni guardar ratios de otro usuario."));
            return;
        }
        if (isRatioEditBlocked()) {
            log.warn("⚠️ Intento de guardar ratio bloqueado: El ratio tiene posiciones abiertas en la cuenta.");
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_WARN,
                            "Modificación Bloqueada", "No se puede guardar: El ratio tiene posiciones abiertas en la cuenta."));
            return;
        }
        if (selectedPair == null || selectedPair.trim().isEmpty() || selectedPair2 == null || selectedPair2.trim().isEmpty()) {
            log.warn("⚠️ Intento de guardar ratio con símbolos incompletos: selectedPair='{}' , selectedPair2='{}'", selectedPair, selectedPair2);
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_WARN,
                            "Símbolos Incompletos", "Debe seleccionar un Numerador y un Denominador válidos para guardar el ratio."));
            return;
        }
        if (selectedPair.equalsIgnoreCase(selectedPair2)) {
            log.warn("⚠️ Intento de guardar ratio con símbolos idénticos.");
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_WARN,
                            "Pares Idénticos", "El Numerador y Denominador deben ser diferentes."));
            return;
        }
        try {
            Integer userId = null;
            if (this.nuevaCuentaUsuarioId != null && securityBean != null && securityBean.isAdmin()) {
                userId = this.nuevaCuentaUsuarioId;
            } else if (securityBean != null) {
                userId = securityBean.getSelectedUserId() != null ? securityBean.getSelectedUserId() : securityBean.getIdUsuario();
            }
            if (userId == null) {
                userId = 1;
            }

            if (this.selectedAccountId == null && this.userAccountsCombo != null && !this.userAccountsCombo.isEmpty()) {
                this.selectedAccountId = this.userAccountsCombo.get(0).getIdCuenta();
            }

            RestTemplate restTemplate = SHARED_REST_TEMPLATE;
            org.springframework.http.HttpHeaders headers = new org.springframework.http.HttpHeaders();
            headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);

            java.util.Map<String, Object> payload = new java.util.HashMap<>();
            if (this.currentRatioId != null) {
                payload.put("id", this.currentRatioId);
            } else if (this.selectedUserRatio != null && this.selectedUserRatio.getId() != null
                    && this.selectedPair != null && this.selectedPair.equalsIgnoreCase(this.selectedUserRatio.getNumerador())
                    && this.selectedPair2 != null && this.selectedPair2.equalsIgnoreCase(this.selectedUserRatio.getDenominador())) {
                payload.put("id", this.selectedUserRatio.getId());
            }
            payload.put("idUsuario", userId);
            payload.put("idCuenta", selectedAccountId);
            payload.put("numerador", selectedPair);
            payload.put("denominador", selectedPair2);
            payload.put("Temporalidad", timeframe != null ? timeframe : "1d");
            payload.put("temporalidad", timeframe != null ? timeframe : "1d");
            payload.put("periodo", daysBack != null ? daysBack : 180);
            payload.put("dias", daysBack != null ? daysBack : 180);
            payload.put("EMARapida", smaPeriodParam != null ? smaPeriodParam : 2);
            payload.put("EMALenta", null);
            payload.put("operar", operar != null ? operar : false);
            payload.put("cierreDivergencia", "Reactivo".equalsIgnoreCase(this.tipoCierre) || "Divergencia".equalsIgnoreCase(this.tipoCierre));
            payload.put("tipoCierre", this.tipoCierre != null ? this.tipoCierre : "Tolerante");
            payload.put("umbralDiferencia", this.umbralDiferencia != null ? this.umbralDiferencia : 0.2);
            payload.put("tipoEntrada", this.tipoEntrada != null ? this.tipoEntrada : "Selectiva");
            payload.put("accionCierre", this.accionCierre != null ? this.accionCierre : "Continua");
            payload.put("salirBreakeven", Boolean.TRUE.equals(this.salirBreakeven));
            payload.put("usarTSL", Boolean.TRUE.equals(this.ratioUsarTSL));
            if (this.startDate != null) {
                boolean isIntradayTf = (timeframe != null && (timeframe.equalsIgnoreCase("1h") || timeframe.equalsIgnoreCase("4h") || timeframe.equalsIgnoreCase("15min") || timeframe.equalsIgnoreCase("30min") || timeframe.equalsIgnoreCase("5min")));
                java.text.SimpleDateFormat sdfStart = isIntradayTf
                        ? new java.text.SimpleDateFormat("yyyy-MM-dd HH:mm:ss")
                        : new java.text.SimpleDateFormat("yyyy-MM-dd");
                payload.put("startDate", sdfStart.format(this.startDate));
                payload.put("fechaInicio", sdfStart.format(this.startDate));
            }

            org.springframework.http.HttpEntity<java.util.Map<String, Object>> requestEntity = new org.springframework.http.HttpEntity<>(payload, headers);

            String url = backendUrl + "/api/v1/user-ratios/guardar";
            log.info("Guardando ratio para idUsuario {}: {}/{} ({}, {} días) [EMARapida={}, Operar={}] en {}",
                    userId, selectedPair, selectedPair2, timeframe, daysBack, smaPeriodParam, operar, url);

            org.springframework.http.ResponseEntity<String> response = restTemplate.postForEntity(url, requestEntity, String.class);

            if (response.getStatusCode().is2xxSuccessful()) {
                this.ratioExistsInDb = true;
                loadUserRatiosList();
                fetchUserRatioDetails();
                analyzePair();
                String operarDesc = Boolean.TRUE.equals(operar) ? "Activado (SI)" : "Desactivado (NO)";
                javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                        new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_INFO,
                                "Ratio Guardado Exitosamente",
                                "Se guardó la selección " + selectedPair + " / " + selectedPair2 +
                                " (" + timeframe + ", " + daysBack + " periodos) con RIDE=" + smaPeriodParam +
                                ", Operar=" + operarDesc + "."));
            } else {
                javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                        new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_ERROR,
                                "Error al Guardar", "No se pudo registrar el ratio."));
            }
        } catch (org.springframework.web.client.HttpStatusCodeException ex) {
            String errorMsg = "No se pudo guardar el ratio.";
            try {
                com.fasterxml.jackson.databind.JsonNode errNode = new com.fasterxml.jackson.databind.ObjectMapper().readTree(ex.getResponseBodyAsString());
                if (errNode.has("message")) {
                    errorMsg = errNode.get("message").asText();
                } else if (errNode.has("detail")) {
                    errorMsg = errNode.get("detail").asText();
                }
            } catch (Exception parseEx) {
                errorMsg = ex.getResponseBodyAsString();
            }
            log.warn("Error backend al guardar ratio: {}", errorMsg);
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_WARN,
                            "Guardado Bloqueado", errorMsg));
        } catch (Exception e) {
            log.error("Excepción al guardar ratio: {}", e.getMessage(), e);
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_ERROR,
                            "Error de Conexión", "Fallo al comunicar con el servidor backend: " + e.getMessage()));
        }
    }

    public void loadUserAccounts() {
        try {
            Integer userId = null;
            if (this.nuevaCuentaUsuarioId != null && securityBean != null && securityBean.isAdmin()) {
                userId = this.nuevaCuentaUsuarioId;
            } else if (securityBean != null) {
                userId = securityBean.getSelectedUserId() != null ? securityBean.getSelectedUserId() : securityBean.getIdUsuario();
            }
            if (userId == null) {
                userId = 1;
            }

            long now = System.currentTimeMillis();
            List<UserAccountDto> cachedAccs = cachedUserAccountsMap.get(userId);
            Long cachedTime = cachedUserAccountsTimestamp.get(userId);
            if (cachedAccs != null && cachedTime != null && (now - cachedTime < ACCOUNTS_TTL_MS)) {
                this.userAccountsCombo = new ArrayList<>(cachedAccs);
                log.info("Cuentas para usuario {} recuperadas instantáneamente desde caché en memoria ({} cuentas).", userId, cachedAccs.size());
                selectDefaultAccount(this.userAccountsCombo);
                return;
            }

            RestTemplate restTemplate = SHARED_REST_TEMPLATE;
            ObjectMapper mapper = SHARED_MAPPER;
            String url = backendUrl + "/api/v1/usuario-cuentas/" + userId;
            log.info("Cargando cuentas asociadas para idUsuario {} desde {}", userId, url);

            String responseStr = restTemplate.getForObject(url, String.class);
            List<UserAccountDto> list = new ArrayList<>();
            if (responseStr != null && !responseStr.isEmpty()) {
                JsonNode rootNode = mapper.readTree(responseStr);
                if (rootNode.isArray()) {
                    for (JsonNode item : rootNode) {
                        UserAccountDto dto = new UserAccountDto();
                        if (item.has("idUsuarioCuenta")) dto.setIdUsuarioCuenta(item.get("idUsuarioCuenta").asInt());
                        if (item.has("idUsuario")) dto.setIdUsuario(item.get("idUsuario").asInt());
                        if (item.has("idCuenta")) dto.setIdCuenta(item.get("idCuenta").asInt());
                        if (item.has("nombreCuenta")) dto.setNombreCuenta(item.get("nombreCuenta").asText());
                        if (item.has("correo") && !item.get("correo").isNull()) dto.setCorreo(item.get("correo").asText());
                        if (item.has("capital") && !item.get("capital").isNull()) dto.setCapital(item.get("capital").asDouble());
                        if (item.has("comision") && !item.get("comision").isNull()) dto.setComision(item.get("comision").asDouble(0.0));
                        if (item.has("riesgoPorOperacion") && !item.get("riesgoPorOperacion").isNull()) dto.setRiesgoPorOperacion(item.get("riesgoPorOperacion").asDouble(1.0));
                        if (item.has("activo") && !item.get("activo").isNull()) dto.setActivo(item.get("activo").asBoolean());
                        list.add(dto);
                    }
                }
            }
            list.sort(java.util.Comparator.comparing(a -> a.getNombreCuenta() != null ? a.getNombreCuenta().trim().toLowerCase(java.util.Locale.ROOT) : ""));
            this.userAccountsCombo = list;
            cachedUserAccountsMap.put(userId, new ArrayList<>(list));
            cachedUserAccountsTimestamp.put(userId, now);
            log.info("Cargadas {} cuentas para el usuario {} y guardadas en caché.", list.size(), userId);

            selectDefaultAccount(this.userAccountsCombo);
        } catch (Exception e) {
            log.error("Error al cargar cuentas del usuario: {}", e.getMessage());
        }
    }

    private void selectDefaultAccount(List<UserAccountDto> list) {
        if (list != null && !list.isEmpty()) {
            boolean accountFound = false;
            if (selectedAccountId != null) {
                for (UserAccountDto acc : list) {
                    if (acc.getIdCuenta().equals(selectedAccountId)) {
                        accountFound = true;
                        break;
                    }
                }
            }
            if (!accountFound) {
                this.selectedAccountId = list.get(0).getIdCuenta();
            }
        } else {
            this.selectedAccountId = null;
        }
    }

    public void onCuentaChange() {
        log.info("Cuenta cambiada en panel lateral a idCuenta={}", selectedAccountId);
        loadUserRatiosList();
        loadAllActiveCycles();
        this.crucesEmaLoaded = false;
        this.realTradesLoaded = false;
        if (this.activeMainTabIndex == 3) {
            loadRealTradesMovimientos();
            this.realTradesLoaded = true;
        }
        if (userRatiosList != null && !userRatiosList.isEmpty()) {
            UserRatioDto firstRatio = userRatiosList.get(0);
            onSelectUserRatio(firstRatio);
            this.activeAccordionIndex = "0";
        } else {
            this.ratioExistsInDb = false;
            this.operar = false;
            this.selectedUserRatio = null;
            this.activeAccordionIndex = "0";
            fetchUserRatioDetails();
            analyzePair();
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_INFO,
                            "Cuenta Seleccionada", "No hay ratios registrados para esta cuenta."));
        }

        strategyLoadedAt.clear();
        marginHealthLastFetchTs.clear();
        if ("CART".equals(this.activeStrategy)) {
            initCartState();
        } else if ("SNIPER".equals(this.activeStrategy)) {
            initSniperState();
        } else if ("BREAKOUT".equals(this.activeStrategy)) {
            initBreakoutState();
        } else if ("SILVERBULLET".equals(this.activeStrategy)) {
            initSilverBulletState();
        } else if ("QTREND".equals(this.activeStrategy)) {
            initQTrendState();
        } else if ("ICHIMOKU".equals(this.activeStrategy)) {
            initIchimokuState();
        } else if ("VWAP".equals(this.activeStrategy)) {
            initVwapState();
        } else if ("PATRON4H".equals(this.activeStrategy)) {
            initPatron4hState();
        } else if ("SPEEDBOT".equals(this.activeStrategy)) {
            initSpeedBotState();
        }
        try {
            if (org.primefaces.PrimeFaces.current() != null && org.primefaces.PrimeFaces.current().isAjaxRequest()) {
                org.primefaces.PrimeFaces.current().ajax().update("aetherForm:activeStrategyContainer");
            }
        } catch (Exception ignored) {}
    }

    public void onUsuarioChange() {
        Integer userId = null;
        if (securityBean != null) {
            userId = securityBean.getSelectedUserId() != null ? securityBean.getSelectedUserId() : securityBean.getIdUsuario();
        }
        log.info("Usuario seleccionado cambiado en cabecera de configuración: idUsuario={}", userId);
        this.selectedAccountId = null;
        loadUserAccounts();
        loadUserRatiosList();
        loadAllActiveCycles();

        if (userRatiosList != null && !userRatiosList.isEmpty()) {
            UserRatioDto firstRatio = userRatiosList.get(0);
            log.info("Cargando primer ratio del usuario {}: {} / {}", userId, firstRatio.getNumerador(), firstRatio.getDenominador());
            onSelectUserRatio(firstRatio);
            this.activeAccordionIndex = "0"; // Mantener abierta la sección 1 para ver la tabla del usuario
        } else {
            log.info("El usuario {} no tiene ratios guardados. Restableciendo estado.", userId);
            this.ratioExistsInDb = false;
            this.operar = false;
            this.selectedUserRatio = null;
            this.activeAccordionIndex = "0";
            fetchUserRatioDetails();
            analyzePair();
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_INFO,
                            "Usuario Seleccionado", "El usuario seleccionado no tiene ratios guardados."));
        }

        strategyLoadedAt.clear();
        marginHealthLastFetchTs.clear();
        if ("CART".equals(this.activeStrategy)) {
            initCartState();
        } else if ("SNIPER".equals(this.activeStrategy)) {
            initSniperState();
        } else if ("BREAKOUT".equals(this.activeStrategy)) {
            initBreakoutState();
        } else if ("SILVERBULLET".equals(this.activeStrategy)) {
            initSilverBulletState();
        } else if ("QTREND".equals(this.activeStrategy)) {
            initQTrendState();
        } else if ("ICHIMOKU".equals(this.activeStrategy)) {
            initIchimokuState();
        } else if ("VWAP".equals(this.activeStrategy)) {
            initVwapState();
        } else if ("PATRON4H".equals(this.activeStrategy)) {
            initPatron4hState();
        } else if ("SPEEDBOT".equals(this.activeStrategy)) {
            initSpeedBotState();
        }
        try {
            if (org.primefaces.PrimeFaces.current() != null && org.primefaces.PrimeFaces.current().isAjaxRequest()) {
                org.primefaces.PrimeFaces.current().ajax().update("aetherForm:activeStrategyContainer");
            }
        } catch (Exception ignored) {}
    }

    public void onOperarToggle() {
        if (isReadOnly()) {
            log.warn("⚠️ Intento de cambiar operar bloqueado: Modo solo lectura para otro usuario.");
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_WARN,
                            "Modo Solo Lectura", "No puedes modificar el estado de operar de otro usuario."));
            return;
        }
        log.info("Estado de Operar actualizado a {} para {} / {}. Actualizando únicamente campo operar...", operar, selectedPair, selectedPair2);
        actualizarOperar();
    }

    public void actualizarOperar() {
        try {
            if (this.selectedPair == null || this.selectedPair2 == null) return;

            Integer userId = null;
            if (securityBean != null) {
                userId = securityBean.getSelectedUserId() != null ? securityBean.getSelectedUserId() : securityBean.getIdUsuario();
            }
            if (userId == null) {
                userId = 1;
            }

            if (this.selectedAccountId == null && this.userAccountsCombo != null && !this.userAccountsCombo.isEmpty()) {
                this.selectedAccountId = this.userAccountsCombo.get(0).getIdCuenta();
            }

            RestTemplate restTemplate = SHARED_REST_TEMPLATE;
            org.springframework.http.HttpHeaders headers = new org.springframework.http.HttpHeaders();
            headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);

            java.util.Map<String, Object> payload = new java.util.HashMap<>();
            payload.put("idUsuario", userId);
            payload.put("idCuenta", this.selectedAccountId);
            payload.put("numerador", this.selectedPair);
            payload.put("denominador", this.selectedPair2);
            payload.put("operar", Boolean.TRUE.equals(this.operar));

            org.springframework.http.HttpEntity<java.util.Map<String, Object>> requestEntity = new org.springframework.http.HttpEntity<>(payload, headers);
            String url = backendUrl + "/api/v1/user-ratios/update-operar";
            org.springframework.http.ResponseEntity<String> response = restTemplate.postForEntity(url, requestEntity, String.class);
            if (response.getStatusCode().is2xxSuccessful()) {
                loadUserRatiosList();
                String estado = Boolean.TRUE.equals(this.operar) ? "Activada" : "Desactivada";
                javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                        new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_INFO,
                                "Generar Órdenes", "Generación de órdenes " + estado + " para " + this.selectedPair + "/" + this.selectedPair2));
            }
        } catch (Exception e) {
            log.error("Error al actualizar operar: {}", e.getMessage());
        }
    }

        public void loadUserRatiosList() {
        try {
            Integer userId = null;
            if (this.nuevaCuentaUsuarioId != null && securityBean != null && securityBean.isAdmin()) {
                userId = this.nuevaCuentaUsuarioId;
            } else if (securityBean != null) {
                userId = securityBean.getSelectedUserId() != null ? securityBean.getSelectedUserId() : securityBean.getIdUsuario();
            }
            if (userId == null) {
                userId = 1;
            }

            RestTemplate restTemplate = SHARED_REST_TEMPLATE;
            ObjectMapper mapper = SHARED_MAPPER;
            String url = backendUrl + "/api/v1/user-ratios/" + userId + (selectedAccountId != null ? "?idCuenta=" + selectedAccountId : "");
            log.info("Cargando lista de ratios guardados para idUsuario {} desde {}", userId, url);

            String responseStr = restTemplate.getForObject(url, String.class);
            List<UserRatioDto> list = new ArrayList<>();
            if (responseStr != null && !responseStr.isEmpty()) {
                JsonNode rootNode = mapper.readTree(responseStr);
                if (rootNode.isArray()) {
                    for (JsonNode item : rootNode) {
                        UserRatioDto dto = new UserRatioDto();
                        if (item.has("id")) dto.setId(item.get("id").asInt());
                        if (item.has("idUsuario")) dto.setIdUsuario(item.get("idUsuario").asInt());
                        if (item.has("idCuenta") && !item.get("idCuenta").isNull()) dto.setIdCuenta(item.get("idCuenta").asInt());
                        if (item.has("numerador")) dto.setNumerador(item.get("numerador").asText());
                        if (item.has("denominador")) dto.setDenominador(item.get("denominador").asText());
                        if (item.has("Temporalidad") && !item.get("Temporalidad").isNull()) {
                            dto.setTemporalidad(item.get("Temporalidad").asText());
                        } else if (item.has("temporalidad") && !item.get("temporalidad").isNull()) {
                            dto.setTemporalidad(item.get("temporalidad").asText());
                        } else if (item.has("periodo") && !item.get("periodo").isNull() && !item.get("periodo").isInt()) {
                            dto.setTemporalidad(item.get("periodo").asText());
                        }

                        if (item.has("periodo") && !item.get("periodo").isNull() && item.get("periodo").isInt()) {
                            dto.setPeriodo(item.get("periodo").asInt());
                        } else if (item.has("dias") && !item.get("dias").isNull()) {
                            dto.setPeriodo(item.get("dias").asInt());
                        }
                        if (item.has("EMARapida") && !item.get("EMARapida").isNull()) dto.setEmaRapida(item.get("EMARapida").asInt());
                        if (item.has("EMALenta") && !item.get("EMALenta").isNull()) dto.setEmaLenta(item.get("EMALenta").asInt());
                        if (item.has("operar") && !item.get("operar").isNull()) dto.setOperar(item.get("operar").asBoolean(true));
                        else dto.setOperar(true);
                        if (item.has("hasOpenTrades") && !item.get("hasOpenTrades").isNull()) dto.setHasOpenTrades(item.get("hasOpenTrades").asBoolean());
                        else dto.setHasOpenTrades(false);
                        if (item.has("tipoCierre") && !item.get("tipoCierre").isNull()) {
                            dto.setTipoCierre(item.get("tipoCierre").asText());
                        } else if (item.has("cierreDivergencia") && !item.get("cierreDivergencia").isNull()) {
                            dto.setTipoCierre(item.get("cierreDivergencia").asBoolean() ? "Reactivo" : "Sincrono");
                        } else {
                            dto.setTipoCierre("Tolerante");
                        }
                        if (item.has("umbralDiferencia") && !item.get("umbralDiferencia").isNull()) {
                            dto.setUmbralDiferencia(item.get("umbralDiferencia").asDouble());
                        } else {
                            dto.setUmbralDiferencia(0.2);
                        }
                        if (item.has("cierreDivergencia") && !item.get("cierreDivergencia").isNull()) dto.setCierreDivergencia(item.get("cierreDivergencia").asBoolean());
                        else dto.setCierreDivergencia(true);
                        if (item.has("tipoEntrada") && !item.get("tipoEntrada").isNull()) dto.setTipoEntrada(item.get("tipoEntrada").asText());
                        else dto.setTipoEntrada("Selectiva");
                        if (item.has("accionCierre") && !item.get("accionCierre").isNull()) dto.setAccionCierre(item.get("accionCierre").asText());
                        else dto.setAccionCierre("Continua");
                        if (item.has("salirBreakeven") && !item.get("salirBreakeven").isNull()) dto.setSalirBreakeven(item.get("salirBreakeven").asBoolean());
                        else dto.setSalirBreakeven(false);
                        if (item.has("usarTSL") && !item.get("usarTSL").isNull()) dto.setUsarTSL(item.get("usarTSL").asBoolean(true));
                        else dto.setUsarTSL(true);
                        if (item.has("origen") && !item.get("origen").isNull()) dto.setOrigen(item.get("origen").asText());
                        if (item.has("estadoRecomendacion") && !item.get("estadoRecomendacion").isNull()) dto.setEstadoRecomendacion(item.get("estadoRecomendacion").asText());
                        if (item.has("fechaRecomendacion") && !item.get("fechaRecomendacion").isNull()) dto.setFechaRecomendacion(item.get("fechaRecomendacion").asText());
                        if (item.has("createdAt") && !item.get("createdAt").isNull()) dto.setCreatedAt(item.get("createdAt").asText());
                        if (item.has("fixedMinA") && !item.get("fixedMinA").isNull()) dto.setFixedMinA(item.get("fixedMinA").asDouble());
                        if (item.has("fixedMaxA") && !item.get("fixedMaxA").isNull()) dto.setFixedMaxA(item.get("fixedMaxA").asDouble());
                        if (item.has("fixedMinB") && !item.get("fixedMinB").isNull()) dto.setFixedMinB(item.get("fixedMinB").asDouble());
                        if (item.has("fixedMaxB") && !item.get("fixedMaxB").isNull()) dto.setFixedMaxB(item.get("fixedMaxB").asDouble());
                        if (item.has("pnlPct") && !item.get("pnlPct").isNull()) dto.setPnlPct(item.get("pnlPct").asDouble());
                        if (item.has("totalWeekMargin") && !item.get("totalWeekMargin").isNull()) dto.setTotalWeekMargin(item.get("totalWeekMargin").asDouble());
                        if (item.has("compatible") && !item.get("compatible").isNull()) dto.setCompatible(item.get("compatible").asBoolean(true));
                        dto.setInsufficientCapital(item.path("insufficientCapital").asBoolean(false));
                        dto.setInsufficientCapitalReason(item.path("insufficientCapitalReason").asText(""));
                        dto.setLossUsdAlert(item.path("lossUsdAlert").asBoolean(false));
                        dto.setLossUsdLimit(item.path("lossUsdLimit").asDouble(0.0));
                        dto.setPorcentajePerdida(item.path("porcentajePerdida").asDouble(1.5));
                        dto.setPriorityRank(item.path("priorityRank").asInt(999999));
                        if (item.has("incompatibleReason") && !item.get("incompatibleReason").isNull()) dto.setIncompatibleReason(item.get("incompatibleReason").asText(""));
                        if (item.has("netProfit") && !item.get("netProfit").isNull()) dto.setNetProfit(item.get("netProfit").asDouble());
                        if (item.has("openPnl") && !item.get("openPnl").isNull()) dto.setOpenPnl(item.get("openPnl").asDouble());
                        if (item.has("closedTrades") && !item.get("closedTrades").isNull()) dto.setClosedTrades(item.get("closedTrades").asInt());
                        if (item.has("openTrades") && !item.get("openTrades").isNull()) dto.setOpenTrades(item.get("openTrades").asInt());
                        if (item.has("winningTrades") && !item.get("winningTrades").isNull()) dto.setWinningTrades(item.get("winningTrades").asInt());
                        if (item.has("winRate") && !item.get("winRate").isNull()) dto.setWinRate(item.get("winRate").asDouble());
                        if (item.has("estimatedCrossPnl") && !item.get("estimatedCrossPnl").isNull()) dto.setEstimatedCrossPnl(item.get("estimatedCrossPnl").asDouble());
                        if (item.has("crossProgressPct") && !item.get("crossProgressPct").isNull()) dto.setCrossProgressPct(item.get("crossProgressPct").asDouble());
                        if (item.has("borrado") && !item.get("borrado").isNull()) {
                            boolean isBorrado = item.get("borrado").asBoolean();
                            dto.setBorrado(isBorrado);
                            if (isBorrado) continue;
                        }
                        list.add(dto);
                    }
                }
            }
                        sortSec1ByPlaDescThenAlpha(list);
                        this.userRatiosList = list;
            log.info("Cargados {} ratios guardados para el usuario {}", list.size(), userId);
            try {
                if (org.primefaces.PrimeFaces.current() != null && org.primefaces.PrimeFaces.current().isAjaxRequest()) {
                    org.primefaces.PrimeFaces.current().ajax().update("aetherForm:mainTabView:leftAccordion:userRatiosTable", "aetherForm:mainTabView:leftAccordion");
                }
            } catch (Exception ignored) {}
        } catch (Exception e) {
            log.error("Error al cargar lista de user_ratios: {}", e.getMessage());
        }
    }

        public void onRowSelect(org.primefaces.event.SelectEvent<UserRatioDto> event) {
        if (event != null && event.getObject() != null) {
            onSelectUserRatio(event.getObject());
        }
    }


    private java.util.Date parseExactDate(String createdAtStr) {
        if (createdAtStr == null || createdAtStr.trim().isEmpty()) return null;
        try {
            String cAt = createdAtStr.replace("T", " ").trim();
            if (cAt.contains(".")) {
                cAt = cAt.substring(0, cAt.indexOf("."));
            }
            if (cAt.length() == 10) {
                return new java.text.SimpleDateFormat("yyyy-MM-dd").parse(cAt);
            }
            return new java.text.SimpleDateFormat("yyyy-MM-dd HH:mm:ss").parse(cAt);
        } catch (Exception e) {
            log.error("Error al parsear fecha exacta: {}", createdAtStr, e);
            return null;
        }
    }

    private java.util.Date calculateEffectiveStartDate(String createdAtStr, String timeframe, int dias) {
        if (createdAtStr == null || createdAtStr.trim().isEmpty()) return null;
        try {
            java.util.Date createdDate = parseExactDate(createdAtStr);
            if (createdDate == null) return null;

            java.util.Calendar cal = java.util.Calendar.getInstance();
            cal.setTime(createdDate);

            if (timeframe == null) timeframe = "1h";
            String tf = timeframe.toLowerCase().trim();
            int amountToSubtract = dias;

            if (tf.equals("1month") || tf.equals("1m") || tf.contains("mo")) {
                cal.add(java.util.Calendar.MONTH, -amountToSubtract);
            } else if (tf.equals("1week") || tf.equals("1w") || tf.contains("w")) {
                cal.add(java.util.Calendar.WEEK_OF_YEAR, -amountToSubtract);
            } else if (tf.equals("1d") || tf.contains("d")) {
                cal.add(java.util.Calendar.DAY_OF_YEAR, -amountToSubtract);
            } else if (tf.contains("h")) {
                int hoursPerPeriod = 1;
                if (tf.contains("4")) hoursPerPeriod = 4;
                cal.add(java.util.Calendar.HOUR_OF_DAY, -(amountToSubtract * hoursPerPeriod));
            } else if (tf.contains("min") || tf.contains("m")) {
                int minutesPerPeriod = 1;
                if (tf.contains("15")) minutesPerPeriod = 15;
                else if (tf.contains("30")) minutesPerPeriod = 30;
                else if (tf.contains("5")) minutesPerPeriod = 5;
                cal.add(java.util.Calendar.MINUTE, -(amountToSubtract * minutesPerPeriod));
            } else {
                cal.add(java.util.Calendar.HOUR_OF_DAY, -amountToSubtract);
            }
            return cal.getTime();
        } catch (Exception e) {
            log.error("Error calculando effectiveStartDate: ", e);
            return null;
        }
    }

    public void onSelectUserRatio(UserRatioDto ratio) {
        if (ratio == null) return;
        if (ratio.isNuevaRecomendacion()) {
            marcarRecomendacionRevisada("RATIO", ratio.getId());
            ratio.setEstadoRecomendacion("REVISADA");
        }
        log.info("Seleccionado ratio desde acordeón: {} / {} (temporalidad={}, periodo={}, fast={}, slow={}, operar={})",
                ratio.getNumerador(), ratio.getDenominador(), ratio.getTemporalidad(), ratio.getPeriodo(), ratio.getEmaRapida(), ratio.getEmaLenta(), ratio.getOperar());
        this.selectedUserRatio = ratio;
        this.currentRatioId = (ratio != null) ? ratio.getId() : null;
        if (ratio.getCreatedAt() != null) {
            this.ratioCreatedAt = ratio.getCreatedAt().replace("T", " ").trim();
        } else {
            this.ratioCreatedAt = "";
        }
        if (ratio.getIdCuenta() != null) {
            this.selectedAccountId = ratio.getIdCuenta();
        }
        loadAllActiveCycles();
        this.crucesEmaLoaded = false;
        this.realTradesLoaded = false;
        this.selectedPair = ratio.getNumerador();
        this.selectedPair2 = ratio.getDenominador();
        loadCorrelationsForSelectedPair();

        if (ratio.getTemporalidad() != null && !ratio.getTemporalidad().trim().isEmpty()) {
            this.timeframe = ratio.getTemporalidad().trim();
        }
        if (ratio.getPeriodo() != null && ratio.getPeriodo() > 0) {
            this.daysBack = ratio.getPeriodo();
        }
        if (ratio.getEmaRapida() != null && ratio.getEmaRapida() > 0) {
            this.smaPeriodParam = ratio.getEmaRapida();
        }
        if (ratio.getEmaLenta() != null && ratio.getEmaLenta() > 0) {
            this.emaSlowPeriodParam = ratio.getEmaLenta();
        }

        if (ratio.getCreatedAt() != null && !ratio.getCreatedAt().isEmpty()) {
            this.startDate = calculateEffectiveStartDate(ratio.getCreatedAt(), this.timeframe, this.daysBack);
            log.info("START DATE (Accordion) configurada restando {} periodos ({}) a createdAt ({}): {}", this.daysBack, this.timeframe, ratio.getCreatedAt(), this.startDate);
        } else {
            this.startDate = null;
        }
        this.signalBtFixedMinA = ratio.getFixedMinA();
        this.signalBtFixedMaxA = ratio.getFixedMaxA();
        this.signalBtFixedMinB = ratio.getFixedMinB();
        this.signalBtFixedMaxB = ratio.getFixedMaxB();
        this.operar = Boolean.TRUE.equals(ratio.getOperar());
        this.setTipoCierre(ratio.getTipoCierre() != null ? ratio.getTipoCierre() : "Tolerante");
        this.umbralDiferencia = ratio.getUmbralDiferencia() != null ? ratio.getUmbralDiferencia() : 0.2;
        this.cierreDivergencia = "Divergencia".equalsIgnoreCase(this.tipoCierre);
        this.tipoEntrada = ratio.getTipoEntrada() != null ? ratio.getTipoEntrada() : "Selectiva";
        this.accionCierre = ratio.getAccionCierre() != null ? ratio.getAccionCierre() : "Continua";
        this.salirBreakeven = ratio.getSalirBreakeven() != null ? ratio.getSalirBreakeven() : false;
        this.ratioUsarTSL = ratio.getUsarTSL() != null ? ratio.getUsarTSL() : true;
        this.hasActiveTradesInDb = Boolean.TRUE.equals(ratio.getHasOpenTrades());
        this.ratioExistsInDb = true;
        this.activeAccordionIndex = "1";

        this.crucesEmaLoaded = false;
        loadDenominatorsReturns();
        analyzePair();

        javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_INFO,
                        "Ratio Cargado", "Se cargó la configuración de " + selectedPair + " / " + selectedPair2 + " (" + timeframe + ")"));
    }

    public void fetchUserRatioDetails() {
        log.info("Consultando BD al seleccionar Denominador para {} / {}", selectedPair, selectedPair2);
        try {
            Integer userId = null;
            if (this.nuevaCuentaUsuarioId != null && securityBean != null && securityBean.isAdmin()) {
                userId = this.nuevaCuentaUsuarioId;
            } else if (securityBean != null) {
                userId = securityBean.getSelectedUserId() != null ? securityBean.getSelectedUserId() : securityBean.getIdUsuario();
            }
            if (userId == null) {
                userId = 1;
            }

            RestTemplate restTemplate = SHARED_REST_TEMPLATE;
            ObjectMapper mapper = SHARED_MAPPER;
            String url = String.format("%s/api/v1/user-ratios/buscar?numerador=%s&denominador=%s" + (selectedAccountId != null ? "&idCuenta=" + selectedAccountId : "&idUsuario=" + userId),
                    backendUrl,
                    java.net.URLEncoder.encode(selectedPair != null ? selectedPair : "", "UTF-8"),
                    java.net.URLEncoder.encode(selectedPair2 != null ? selectedPair2 : "", "UTF-8"));

            log.info("Buscando relación guardada en backend: {}", url);
            java.net.URI uri = java.net.URI.create(url);
            String responseStr = restTemplate.getForObject(uri, String.class);

            if (responseStr != null && !responseStr.isEmpty()) {
                JsonNode rootNode = mapper.readTree(responseStr);
                if (rootNode.has("found") && rootNode.get("found").asBoolean()) {
                    this.ratioExistsInDb = true;
                    if (rootNode.has("id") && !rootNode.get("id").isNull()) {
                        this.currentRatioId = rootNode.get("id").asInt();
                        if (this.selectedUserRatio != null) {
                            this.selectedUserRatio.setId(this.currentRatioId);
                        }
                    }
                    if (rootNode.has("Temporalidad") && !rootNode.get("Temporalidad").isNull()) {
                        this.timeframe = rootNode.get("Temporalidad").asText();
                    } else if (rootNode.has("temporalidad") && !rootNode.get("temporalidad").isNull()) {
                        this.timeframe = rootNode.get("temporalidad").asText();
                    } else if (rootNode.has("periodo") && !rootNode.get("periodo").isNull() && !rootNode.get("periodo").isInt()) {
                        this.timeframe = rootNode.get("periodo").asText();
                    }
                    if (rootNode.has("periodo") && !rootNode.get("periodo").isNull() && rootNode.get("periodo").isInt()) {
                        this.daysBack = rootNode.get("periodo").asInt();
                    } else if (rootNode.has("dias") && !rootNode.get("dias").isNull()) {
                        this.daysBack = rootNode.get("dias").asInt();
                    }
                    // Leer createdAt de la BD para fijar startDate restando n periodos
                    if (rootNode.has("createdAt") && !rootNode.get("createdAt").isNull()) {
                        String cAtStr = rootNode.get("createdAt").asText();
                        this.ratioCreatedAt = cAtStr.replace("T", " ").trim();
                        if (selectedUserRatio != null) {
                            selectedUserRatio.setCreatedAt(cAtStr);
                        }
                        java.util.Date dbStartDate = calculateEffectiveStartDate(cAtStr, this.timeframe, this.daysBack);
                        if (dbStartDate != null) {
                            this.startDate = dbStartDate;
                            log.info("START DATE (fetchUserRatioDetails) configurada restando {} periodos ({}) a createdAt de BD: {}", this.daysBack, this.timeframe, this.startDate);
                        } else {
                            calculateStartDateFromPeriods();
                            log.info("START DATE (fetchUserRatioDetails) calculada por periodos (createdAt no parseable): {}", this.startDate);
                        }
                    } else {
                        calculateStartDateFromPeriods();
                        log.info("START DATE (fetchUserRatioDetails) calculada por periodos (sin createdAt): {}", this.startDate);
                    }
                    if (rootNode.has("EMARapida") && !rootNode.get("EMARapida").isNull()) {
                        this.smaPeriodParam = rootNode.get("EMARapida").asInt();
                    }
                    if (rootNode.has("EMALenta") && !rootNode.get("EMALenta").isNull()) {
                        this.emaSlowPeriodParam = rootNode.get("EMALenta").asInt();
                    }
                    if (rootNode.has("operar") && !rootNode.get("operar").isNull()) {
                        this.operar = rootNode.get("operar").asBoolean();
                    } else {
                        this.operar = false;
                    }
                    if (rootNode.has("hasOpenTrades") && !rootNode.get("hasOpenTrades").isNull()) {
                        this.hasActiveTradesInDb = rootNode.get("hasOpenTrades").asBoolean();
                    } else {
                        this.hasActiveTradesInDb = false;
                    }
                    if (rootNode.has("tipoCierre") && !rootNode.get("tipoCierre").isNull()) {
                        this.setTipoCierre(rootNode.get("tipoCierre").asText());
                    } else if (rootNode.has("cierreDivergencia") && !rootNode.get("cierreDivergencia").isNull()) {
                        this.setTipoCierre(rootNode.get("cierreDivergencia").asBoolean() ? "Reactivo" : "Sincrono");
                    } else {
                        this.setTipoCierre("Tolerante");
                    }
                    if (rootNode.has("umbralDiferencia") && !rootNode.get("umbralDiferencia").isNull()) {
                        this.umbralDiferencia = rootNode.get("umbralDiferencia").asDouble();
                    } else {
                        this.umbralDiferencia = 0.2;
                    }
                    this.cierreDivergencia = "Divergencia".equalsIgnoreCase(this.tipoCierre);
                    if (rootNode.has("tipoEntrada") && !rootNode.get("tipoEntrada").isNull()) {
                        this.tipoEntrada = rootNode.get("tipoEntrada").asText();
                    } else {
                        this.tipoEntrada = "Selectiva";
                    }
                    if (rootNode.has("accionCierre") && !rootNode.get("accionCierre").isNull()) {
                        this.accionCierre = rootNode.get("accionCierre").asText();
                    } else {
                        this.accionCierre = "Continua";
                    }
                    if (rootNode.has("salirBreakeven") && !rootNode.get("salirBreakeven").isNull()) {
                        this.salirBreakeven = rootNode.get("salirBreakeven").asBoolean();
                    } else {
                        this.salirBreakeven = false;
                    }
                    if (rootNode.has("fixedMinA") && !rootNode.get("fixedMinA").isNull()) {
                        this.signalBtFixedMinA = rootNode.get("fixedMinA").asDouble();
                    } else {
                        this.signalBtFixedMinA = null;
                    }
                    if (rootNode.has("fixedMaxA") && !rootNode.get("fixedMaxA").isNull()) {
                        this.signalBtFixedMaxA = rootNode.get("fixedMaxA").asDouble();
                    } else {
                        this.signalBtFixedMaxA = null;
                    }
                    if (rootNode.has("fixedMinB") && !rootNode.get("fixedMinB").isNull()) {
                        this.signalBtFixedMinB = rootNode.get("fixedMinB").asDouble();
                    } else {
                        this.signalBtFixedMinB = null;
                    }
                    if (rootNode.has("fixedMaxB") && !rootNode.get("fixedMaxB").isNull()) {
                        this.signalBtFixedMaxB = rootNode.get("fixedMaxB").asDouble();
                    } else {
                        this.signalBtFixedMaxB = null;
                    }
                    log.info("✅ Configuración recuperada de BD para {}/{}: timeframe={}, dias={}, EMARapida={}, EMALenta={}, operar={}",
                            selectedPair, selectedPair2, timeframe, daysBack, smaPeriodParam, emaSlowPeriodParam, operar);

                    javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                            new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_INFO,
                                    "Configuración Cargada", "Se cargó la calibración guardada para " + selectedPair + " / " + selectedPair2));
                } else {
                    log.info("ℹ️ No existe registro en BD para {}/{}. Aplicando valores por defecto.", selectedPair, selectedPair2);
                    this.ratioExistsInDb = false;
                    this.currentRatioId = null;
                    this.ratioCreatedAt = "";
                    this.selectedUserRatio = null;
                    this.smaPeriodParam = 2;
                    this.emaSlowPeriodParam = 15;
                    this.timeframe = "1h";
                    this.daysBack = 180;
                    this.operar = false;
                    this.hasActiveTradesInDb = false;
                    calculateStartDateFromPeriods();
                }
            }
        } catch (Exception e) {
            log.error("Error al buscar la configuración guardada del ratio: {}", e.getMessage());
        }
    }

    public void borrarRatio() {
        if (isReadOnly()) {
            log.warn("⚠️ Intento de borrar ratio bloqueado: Modo solo lectura para otro usuario.");
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_WARN,
                            "Modo Solo Lectura", "No puedes eliminar ratios de otro usuario."));
            return;
        }
        if (this.hasActiveTradesInDb) {
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_WARN,
                            "Operación Bloqueada", "No se puede borrar el ratio porque tiene registros activos (no cerrados) en la tabla trades."));
            return;
        }
        try {
            Integer userId = null;
            if (this.nuevaCuentaUsuarioId != null && securityBean != null && securityBean.isAdmin()) {
                userId = this.nuevaCuentaUsuarioId;
            } else if (securityBean != null) {
                userId = securityBean.getSelectedUserId() != null ? securityBean.getSelectedUserId() : securityBean.getIdUsuario();
            }
            if (userId == null) {
                userId = 1;
            }

            RestTemplate restTemplate = SHARED_REST_TEMPLATE;
            org.springframework.http.HttpHeaders headers = new org.springframework.http.HttpHeaders();
            headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);

            java.util.Map<String, Object> payload = new java.util.HashMap<>();
            if (this.currentRatioId != null) {
                payload.put("id", this.currentRatioId);
            } else if (this.selectedUserRatio != null && this.selectedUserRatio.getId() != null
                    && this.selectedPair != null && this.selectedPair.equalsIgnoreCase(this.selectedUserRatio.getNumerador())
                    && this.selectedPair2 != null && this.selectedPair2.equalsIgnoreCase(this.selectedUserRatio.getDenominador())) {
                payload.put("id", this.selectedUserRatio.getId());
            }
            payload.put("idUsuario", userId);
            payload.put("idCuenta", selectedAccountId);
            payload.put("numerador", selectedPair);
            payload.put("denominador", selectedPair2);

            org.springframework.http.HttpEntity<java.util.Map<String, Object>> requestEntity = new org.springframework.http.HttpEntity<>(payload, headers);

            String url = backendUrl + "/api/v1/user-ratios/borrar";
            log.info("Eliminando ratio por índice compuesto para idUsuario {}: {}/{} en {}", userId, selectedPair, selectedPair2, url);

            org.springframework.http.ResponseEntity<String> response = restTemplate.postForEntity(url, requestEntity, String.class);

            if (response.getStatusCode().is2xxSuccessful()) {
                this.ratioExistsInDb = false;
                this.currentRatioId = null;
                this.selectedUserRatio = null;
                this.operar = false;
                loadUserRatiosList();
                String msgText = "Se eliminó el ratio " + selectedPair + " / " + selectedPair2 + ".";
                try {
                    ObjectMapper respMapper = new ObjectMapper();
                    JsonNode respJson = respMapper.readTree(response.getBody());
                    if (respJson.has("message")) {
                        msgText = respJson.get("message").asText();
                    }
                } catch (Exception ignored) {}
                javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                        new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_INFO,
                                "Ratio Eliminado", msgText));
            } else {
                javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                        new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_ERROR,
                                "Error al Borrar", "No se encontró el ratio para eliminar."));
            }
        } catch (Exception e) {
            log.error("Excepción al borrar ratio: {}", e.getMessage(), e);
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_ERROR,
                            "Error de Conexión / Borrado", "No se pudo eliminar el ratio o no existía previamente."));
        }
    }

    public RatioSymbolDto findDtoByPairName(String pairName) {
        if (pairName == null || availablePairs == null) {
            return null;
        }
        for (RatioSymbolDto p : availablePairs) {
            if (pairName.equals(p.getPairName())) {
                return p;
            }
        }
        return null;
    }

    public String getDenominatorReturnFormatted(Object pairObj) {
        if (pairObj == null) return "";
        String pairName = (pairObj instanceof RatioSymbolDto) ? ((RatioSymbolDto) pairObj).getPairName() : pairObj.toString();
        DenominatorOptimizationDto opt = denominatorOptimizationsMap.get(pairName);
        if (opt != null && opt.isHasZeroLoss()) {
            return "★ " + opt.getFormatted();
        }
        String val = denominatorReturnsMap.get(pairName);
        if (val == null) {
            return (opt != null) ? opt.getFormatted() : "";
        }
        Boolean isPos = denominatorIsPositiveMap.get(pairName);
        if (Boolean.FALSE.equals(isPos) || val.startsWith("-") || "Pérdida".equalsIgnoreCase(val) || "Perdida".equalsIgnoreCase(val)) {
            return "Pérdida";
        }
        return val;
    }

    public String getDenominatorReturnStyle(Object pairObj) {
        if (pairObj == null) return "color: #64748b;";
        String pairName = (pairObj instanceof RatioSymbolDto) ? ((RatioSymbolDto) pairObj).getPairName() : pairObj.toString();
        DenominatorOptimizationDto opt = denominatorOptimizationsMap.get(pairName);
        if (opt != null && opt.isHasZeroLoss()) {
            return "color: #10b981; font-weight: 800;";
        }
        String val = denominatorReturnsMap.get(pairName);
        if ("Pérdida".equalsIgnoreCase(val) || "Perdida".equalsIgnoreCase(val) || (val != null && val.startsWith("-"))) {
            return "color: #dc2626; font-weight: 800;";
        }
        Boolean isPos = denominatorIsPositiveMap.get(pairName);
        if (isPos == null) return (opt != null && opt.isPositive()) ? "color: #16a34a; font-weight: 800;" : "color: #64748b;";
        return isPos ? "color: #16a34a; font-weight: 800;" : "color: #dc2626; font-weight: 800;";
    }

    public String getDenominatorReturnClass(Object pairObj) {
        if (pairObj == null) return "neutral";
        String pairName = (pairObj instanceof RatioSymbolDto) ? ((RatioSymbolDto) pairObj).getPairName() : pairObj.toString();
        DenominatorOptimizationDto opt = denominatorOptimizationsMap.get(pairName);
        if (opt != null && opt.isHasZeroLoss()) {
            return "positive";
        }
        String val = denominatorReturnsMap.get(pairName);
        if (val == null || "0.00%".equals(val) || val.isEmpty()) {
            return (opt != null && opt.isPositive()) ? "positive" : "neutral";
        }
        if ("Pérdida".equalsIgnoreCase(val) || "Perdida".equalsIgnoreCase(val) || val.startsWith("-")) {
            return "negative";
        }
        Boolean isPos = denominatorIsPositiveMap.get(pairName);
        if (isPos == null) return "neutral";
        return isPos ? "positive" : "negative";
    }

    public void loadDenominatorsReturns() {
        loadDenominatorsReturns(false);
    }

    public void loadDenominatorsReturns(boolean forceRefresh) {
        if (selectedPair == null || selectedPair.trim().isEmpty()) {
            return;
        }
        try {
            if (this.startDate == null) {
                calculateStartDateFromPeriods();
            }
            final String fPair = this.selectedPair;
            final String fTimeframe = (this.timeframe != null ? this.timeframe : "1h");
            final int fDays = (this.daysBack != null ? this.daysBack : 180);
            final int fSma = (this.smaPeriodParam != null ? this.smaPeriodParam : 2);
            final Integer fAccountId = this.selectedAccountId;
            final Double fCap = getSelectedAccountCapital();

            boolean isIntradayTf = (fTimeframe.equalsIgnoreCase("1h") || fTimeframe.equalsIgnoreCase("4h")
                    || fTimeframe.equalsIgnoreCase("15min") || fTimeframe.equalsIgnoreCase("30min")
                    || fTimeframe.equalsIgnoreCase("5min"));
            java.text.SimpleDateFormat sdf = isIntradayTf
                    ? new java.text.SimpleDateFormat("yyyy-MM-dd HH:mm:ss")
                    : new java.text.SimpleDateFormat("yyyy-MM-dd");
            String startStr = (startDate != null) ? sdf.format(startDate) : "";
            java.util.Date effEndCruces = getEffectiveEndDate();
            String endStr = (effEndCruces != null) ? sdf.format(effEndCruces) : "";

            java.text.SimpleDateFormat sdfSign = new java.text.SimpleDateFormat("yyyy-MM-dd HH");
            String signStart = (startDate != null) ? sdfSign.format(startDate) : "";
            String signEnd = (effEndCruces != null) ? sdfSign.format(effEndCruces) : "";
            final String signature = fPair + "|" + fTimeframe + "|" + fDays + "|" + signStart + "|" + signEnd + "|" + fSma + "|" + fAccountId;
            long now = System.currentTimeMillis();

            if (!forceRefresh && signature.equals(lastDenominatorsReturnSignature) && (now - lastDenominatorsReturnTime < 120000L)) {
                return;
            }
            if (!forceRefresh && signature.equals(inFlightDenominatorsSignature)) {
                return;
            }
            lastDenominatorsReturnSignature = signature;
            inFlightDenominatorsSignature = signature;

            final String url = String.format(
                    "%s/api/v1/cruces-ema/denominators-return/%s?timeframe=%s&days=%d&start_date=%s&end_date=%s&smaPeriod=%d" +
                    (fAccountId != null ? "&idCuenta=" + fAccountId : "") +
                    (fCap != null ? "&capital=" + fCap : "") +
                    "&leverage=100.0",
                    backendUrl,
                    java.net.URLEncoder.encode(fPair, "UTF-8"),
                    fTimeframe,
                    fDays,
                    java.net.URLEncoder.encode(startStr, "UTF-8"),
                    java.net.URLEncoder.encode(endStr, "UTF-8"),
                    fSma);

            // Ejecutar en segundo plano para no bloquear el login ni el cambio de par en Sección 1
            DENOM_RETURN_EXECUTOR.submit(() -> {
                try {
                    log.info("[Async] Cargando retorno total de denominadores para par base: {}, tf: {}, días: {}", fPair, fTimeframe, fDays);
                    String responseStr = SHARED_REST_TEMPLATE.getForObject(url, String.class);
                    if (responseStr != null && !responseStr.isEmpty()) {
                        JsonNode root = SHARED_MAPPER.readTree(responseStr);
                        if (root.has("returns") && root.get("returns").isObject()) {
                            // Evitar sobrescribir si el usuario ya cambió a otro par más reciente
                            if (!signature.equals(lastDenominatorsReturnSignature)) {
                                return;
                            }
                            JsonNode returnsNode = root.get("returns");
                            Map<String, String> newReturns = new java.util.HashMap<>();
                            Map<String, Boolean> newPos = new java.util.HashMap<>();
                            Map<String, Double> newPct = new java.util.HashMap<>();
                            Map<String, Double> newNet = new java.util.HashMap<>();

                            java.util.Iterator<Map.Entry<String, JsonNode>> fields = returnsNode.fields();
                            while (fields.hasNext()) {
                                Map.Entry<String, JsonNode> entry = fields.next();
                                String sym = entry.getKey();
                                JsonNode valNode = entry.getValue();
                                String fmt = valNode.has("formatted") ? valNode.get("formatted").asText() : "";
                                boolean isPos = valNode.has("isPositive") ? valNode.get("isPositive").asBoolean() : true;
                                double retPct = valNode.has("totalReturnPct") ? valNode.get("totalReturnPct").asDouble() : 0.0;
                                double netProf = valNode.has("netProfit") ? valNode.get("netProfit").asDouble() : 0.0;
                                if (retPct < 0.0 || netProf < 0.0 || !isPos || fmt.startsWith("-") || "Pérdida".equalsIgnoreCase(fmt)) {
                                    fmt = "Pérdida";
                                    isPos = false;
                                }
                                newReturns.put(sym, fmt);
                                newPos.put(sym, isPos);
                                if (valNode.has("totalReturnPct")) newPct.put(sym, retPct);
                                if (valNode.has("netProfit")) newNet.put(sym, netProf);
                            }

                            denominatorReturnsMap.clear();
                            denominatorReturnsMap.putAll(newReturns);
                            denominatorIsPositiveMap.clear();
                            denominatorIsPositiveMap.putAll(newPos);

                            List<RatioSymbolDto> pairsSnapshot = this.availablePairs;
                            if (pairsSnapshot != null) {
                                for (RatioSymbolDto dto : pairsSnapshot) {
                                    String pName = dto.getPairName();
                                    if (newReturns.containsKey(pName)) {
                                        dto.setReturnFormatted(newReturns.get(pName));
                                        if (newPct.containsKey(pName)) dto.setTotalReturnPct(newPct.get(pName));
                                        if (newNet.containsKey(pName)) dto.setNetProfit(newNet.get(pName));
                                    }
                                }
                            }
                            lastDenominatorsReturnTime = System.currentTimeMillis();
                            log.info("[Async] Retornos de denominadores cargados exitosamente: {} registros ({})", newReturns.size(), fPair);
                        }
                    }
                } catch (Exception e) {
                    log.error("[Async] Error al cargar retornos de denominadores para {}: {}", fPair, e.getMessage());
                } finally {
                    if (signature.equals(inFlightDenominatorsSignature)) {
                        inFlightDenominatorsSignature = "";
                    }
                }
            });
        } catch (Exception e) {
            log.error("Error preparando carga asíncrona de retornos de denominadores: {}", e.getMessage());
        }
    }

    public void loadDenominatorsOptimization() {
        if (selectedPair == null || selectedPair.trim().isEmpty()) {
            return;
        }
        try {
            Double curAccCap = getSelectedAccountCapital();
            String url = String.format(
                    "%s/api/v1/cruces-ema/denominators-optimization/%s?timeframe=1h" +
                    (selectedAccountId != null ? "&idCuenta=" + selectedAccountId : "") +
                    (curAccCap != null ? "&capital=" + curAccCap : "") +
                    "&leverage=100.0",
                    backendUrl,
                    java.net.URLEncoder.encode(selectedPair, "UTF-8"));

            RestTemplate restTemplate = SHARED_REST_TEMPLATE;
            ObjectMapper mapper = SHARED_MAPPER;
            String responseStr = restTemplate.getForObject(url, String.class);
            if (responseStr != null && !responseStr.isEmpty()) {
                JsonNode root = mapper.readTree(responseStr);
                if (root.has("recommendations") && root.get("recommendations").isObject()) {
                    JsonNode recsNode = root.get("recommendations");
                    denominatorOptimizationsMap.clear();
                    java.util.Iterator<Map.Entry<String, JsonNode>> fields = recsNode.fields();
                    while (fields.hasNext()) {
                        Map.Entry<String, JsonNode> entry = fields.next();
                        String sym = entry.getKey();
                        JsonNode n = entry.getValue();
                        DenominatorOptimizationDto dto = new DenominatorOptimizationDto();
                        dto.setPair(sym);
                        dto.setPeriod(n.has("period") ? n.get("period").asInt() : 120);
                        dto.setTimeframe(n.has("timeframe") ? n.get("timeframe").asText() : "1h");
                        dto.setTotalTrades(n.has("totalTrades") ? n.get("totalTrades").asInt() : 0);
                        dto.setWinningTrades(n.has("winningTrades") ? n.get("winningTrades").asInt() : 0);
                        dto.setLosingTrades(n.has("losingTrades") ? n.get("losingTrades").asInt() : 0);
                        dto.setWinRate(n.has("winRate") ? n.get("winRate").asDouble() : 0.0);
                        dto.setNetProfit(n.has("netProfit") ? n.get("netProfit").asDouble() : 0.0);
                        dto.setTotalReturnPct(n.has("totalReturnPct") ? n.get("totalReturnPct").asDouble() : 0.0);
                        dto.setHasZeroLoss(n.has("hasZeroLoss") && n.get("hasZeroLoss").asBoolean());
                        dto.setPositive(n.has("isPositive") && n.get("isPositive").asBoolean());
                        dto.setFormatted(n.has("formatted") ? n.get("formatted").asText() : "");

                        denominatorOptimizationsMap.put(sym, dto);

                        if (dto.isHasZeroLoss()) {
                            denominatorReturnsMap.put(sym, "★ " + dto.getFormatted());
                            denominatorIsPositiveMap.put(sym, true);
                        }
                    }
                    log.info("Optimizaciones de denominadores cargadas exitosamente: {} registros", denominatorOptimizationsMap.size());
                }
            }
        } catch (Exception e) {
            log.error("Error al cargar optimización de denominadores: {}", e.getMessage());
        }
    }

    public DenominatorOptimizationDto getSelectedDenominatorOptimization() {
        if (selectedPair2 == null) return null;
        return denominatorOptimizationsMap.get(selectedPair2);
    }

    public Map<String, DenominatorOptimizationDto> getDenominatorOptimizationsMap() {
        return denominatorOptimizationsMap;
    }

    public void applyOptimalCalibration() {
        DenominatorOptimizationDto opt = getSelectedDenominatorOptimization();
        if (opt != null && opt.getPeriod() != null) {
            this.daysBack = opt.getPeriod();
            this.timeframe = "1h";
            calculateStartDateFromPeriods();
            analyzePair();
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(
                            javax.faces.application.FacesMessage.SEVERITY_INFO,
                            "Calibración Óptima Aplicada",
                            "Se configuró " + opt.getPeriod() + " periodos en 1h para " + selectedPair + " / " + selectedPair2 +
                            " (100% efectividad, " + opt.getWinningTrades() + " ganados, 0 pérdidas)."));
        }
    }

    public static class DenominatorOptimizationDto implements java.io.Serializable {
        private static final long serialVersionUID = 1L;
        private String pair;
        private Integer period = 120;
        private String timeframe = "1h";
        private Integer totalTrades = 0;
        private Integer winningTrades = 0;
        private Integer losingTrades = 0;
        private Double winRate = 0.0;
        private Double netProfit = 0.0;
        private Double totalReturnPct = 0.0;
        private boolean hasZeroLoss = false;
        private boolean isPositive = false;
        private String formatted = "";

        public String getPair() { return pair; }
        public void setPair(String pair) { this.pair = pair; }
        public Integer getPeriod() { return period; }
        public void setPeriod(Integer period) { this.period = period; }
        public String getTimeframe() { return timeframe; }
        public void setTimeframe(String timeframe) { this.timeframe = timeframe; }
        public Integer getTotalTrades() { return totalTrades; }
        public void setTotalTrades(Integer totalTrades) { this.totalTrades = totalTrades; }
        public Integer getWinningTrades() { return winningTrades; }
        public void setWinningTrades(Integer winningTrades) { this.winningTrades = winningTrades; }
        public Integer getLosingTrades() { return losingTrades; }
        public void setLosingTrades(Integer losingTrades) { this.losingTrades = losingTrades; }
        public Double getWinRate() { return winRate; }
        public void setWinRate(Double winRate) { this.winRate = winRate; }
        public Double getNetProfit() { return netProfit; }
        public void setNetProfit(Double netProfit) { this.netProfit = netProfit; }
        public Double getTotalReturnPct() { return totalReturnPct; }
        public void setTotalReturnPct(Double totalReturnPct) { this.totalReturnPct = totalReturnPct; }
        public boolean isHasZeroLoss() { return hasZeroLoss; }
        public void setHasZeroLoss(boolean hasZeroLoss) { this.hasZeroLoss = hasZeroLoss; }
        public boolean isPositive() { return isPositive; }
        public void setPositive(boolean positive) { isPositive = positive; }
        public String getFormatted() { return formatted; }
        public void setFormatted(String formatted) { this.formatted = formatted; }
    }

    public List<RatioSymbolDto> getCompatibleDenominators() {
        List<RatioSymbolDto> list = new ArrayList<>();
        if (selectedPair == null || availablePairs == null) {
            return list;
        }
        for (RatioSymbolDto p : availablePairs) {
            if (!p.getPairName().equals(selectedPair)) {
                list.add(p);
            }
        }
        return list;
    }

    public boolean isDenominadorIncompatible(RatioSymbolDto p) {
        if (p == null || selectedPair == null) {
            return false;
        }
        return p.getPairName().equals(selectedPair);
    }

    @SuppressWarnings("unchecked")
    public void loadCorrelationsForSelectedPair() {
        if (selectedPair == null || selectedPair.isEmpty()) {
            return;
        }
        try {
            log.info("Cargando matriz de correlaciones desde backend para par base: {}", selectedPair);
            RestTemplate restTemplate = SHARED_REST_TEMPLATE;
            String url = backendUrl + "/api/v1/correlations/" + java.net.URLEncoder.encode(selectedPair, "UTF-8");

            // Recibir como mapa de String a Object
            java.util.Map<String, Object> corrMap = restTemplate.getForObject(url, java.util.Map.class);
            if (corrMap != null) {
                for (RatioSymbolDto p : availablePairs) {
                    if (p.getPairName() != null) {
                        Object val = corrMap.get(p.getPairName());
                        if (val != null) {
                            if (val instanceof Number) {
                                p.setCorrelationScore(((Number) val).doubleValue());
                            } else {
                                p.setCorrelationScore(Double.parseDouble(val.toString()));
                            }
                        } else {
                            // Si es el mismo par
                            if (selectedPair.equals(p.getPairName())) {
                                p.setCorrelationScore(1.0);
                            } else {
                                p.setCorrelationScore(0.0);
                            }
                        }
                    }
                }
                log.info("Correlaciones actualizadas para el par base: {}", selectedPair);
            }
        } catch (Exception e) {
            log.error("Error al cargar la matriz de correlaciones desde el backend", e);
        }
    }

    public String getCorrelationLabel(RatioSymbolDto p) {
        if (p == null)
            return "";
        if (selectedPair != null && selectedPair.equals(p.getPairName())) {
            return "(Base)";
        }
        if (isDenominadorIncompatible(p)) {
            return "(Incompatible)";
        }
        Double score = p.getCorrelationScore();
        if (score == null)
            score = 0.0;
        return String.format("(r: %+.2f)", score);
    }

    public String getCorrelationStyle(RatioSymbolDto p) {
        if (p == null)
            return "";
        if (selectedPair != null && selectedPair.equals(p.getPairName())) {
            return "color: #7E8C92; opacity: 0.5; text-decoration: line-through; padding: 3px 8px;";
        }
        if (isDenominadorIncompatible(p)) {
            return "color: #7E8C92; opacity: 0.5; text-decoration: line-through; padding: 3px 8px;";
        }
        Double r = p.getCorrelationScore();
        if (r == null)
            r = 0.0;

        if (r >= 0.75) {
            return "color: #059669; padding: 3px 8px; font-weight: bold;";
        } else if (r >= 0.40) {
            return "color: #65a30d; padding: 3px 8px;";
        } else if (r > -0.40) {
            return "color: #6b7280; padding: 3px 8px;";
        } else if (r > -0.75) {
            return "color: #d97706; padding: 3px 8px;";
        } else {
            return "color: #dc2626; padding: 3px 8px; font-weight: bold;";
        }
    }

    public String getCorrelationStyleByPairName(String pairName) {
        if (pairName == null)
            return "";
        RatioSymbolDto p = findDtoByPairName(pairName);
        return getCorrelationStyle(p);
    }

    public String getCorrelationLabelByPairName(String pairName) {
        if (pairName == null)
            return "";
        RatioSymbolDto p = findDtoByPairName(pairName);
        return getCorrelationLabel(p);
    }

    public void resetCalibrationDefaults() {
        log.info("Reseteando calibración a valores dinámicos por defecto...");
        if (selectedPair == null || selectedPair2 == null) {
            this.amplitude = 1.5;
            this.freq = 0.05;
            this.phase = 1.2;
            this.offset = 0.2;
            return;
        }

        String pairKey = (selectedPair.replace("/", "") + "_" + selectedPair2.replace("/", "")).toUpperCase();
        log.info("Clave de calibración dinámica: {}", pairKey);

        switch (pairKey) {
            case "EURUSD_GBPUSD":
            case "GBPUSD_EURUSD":
                this.amplitude = 1.5;
                this.freq = 0.05;
                this.phase = 1.2;
                this.offset = 0.2;
                break;
            case "EURUSD_USDCHF":
            case "USDCHF_EURUSD":
                this.amplitude = 1.5;
                this.freq = 0.05;
                this.phase = 4.34; // 1.2 + PI (espejo)
                this.offset = -0.2;
                break;
            case "AUDUSD_NZDUSD":
            case "NZDUSD_AUDUSD":
                this.amplitude = 1.2;
                this.freq = 0.04;
                this.phase = 1.0;
                this.offset = 0.1;
                break;
            case "XAUUSD_USDJPY":
            case "USDJPY_XAUUSD":
                this.amplitude = 2.0;
                this.freq = 0.08;
                this.phase = 4.5;
                this.offset = 0.3;
                break;
            case "XAUUSD_EURUSD":
            case "EURUSD_XAUUSD":
                this.amplitude = 1.8;
                this.freq = 0.06;
                this.phase = 0.8;
                this.offset = 0.15;
                break;
            case "GBPUSD_USDCHF":
            case "USDCHF_GBPUSD":
                this.amplitude = 1.6;
                this.freq = 0.05;
                this.phase = 4.34;
                this.offset = -0.15;
                break;
            default:
                // Lógica predictiva general por Pearson
                this.amplitude = 1.5;
                this.freq = 0.05;
                this.phase = 1.2;
                this.offset = 0.2;

                RatioSymbolDto den = findDtoByPairName(selectedPair2);
                if (den != null && den.getCorrelationScore() != null && den.getCorrelationScore() < 0) {
                    this.phase = 4.34; // 1.2 + 3.14 (desfase simétrico espejo)
                    this.offset = -0.2;
                    log.info("Fallback Pearson: Correlación negativa detectada (r: {}). Fase acoplada automáticamente a 4.34 y offset a -0.2.", den.getCorrelationScore());
                } else {
                    log.info("Fallback Pearson: Correlación positiva o neutral detectada. Fase por defecto a 1.2 y offset a 0.2.");
                }
                break;
        }
    }

    private void fetchAnalysisData() {
        try {
            RestTemplate restTemplate = SHARED_REST_TEMPLATE;
            String sym = this.selectedPair.replace("/", "-");
            String url = backendUrl + "/api/v1/analisis/conducta/" + sym + "?days=365";
            String response = restTemplate.getForObject(url, String.class);
            ObjectMapper mapper = SHARED_MAPPER;
            JsonNode root = mapper.readTree(response);
            
            if (root.has("error")) {
                log.warn("Error en backend para análisis: " + root.get("error").asText());
                createEmptyModels();
                return;
            }

            prob3PasosModel = createBarModel(root.get("probabilidad_3_pasos"), "Probabilidades de Patrones (3 Días)", "rgba(54, 162, 235, 0.6)", "rgb(54, 162, 235)");
            velStModel = createBarModel(root.get("velocidad_st"), "Histograma Velocidad ST", "rgba(75, 192, 192, 0.6)", "rgb(75, 192, 192)");
            velLtModel = createBarModel(root.get("velocidad_lt"), "Histograma Velocidad LT", "rgba(153, 102, 255, 0.6)", "rgb(153, 102, 255)");
            
        } catch (Exception e) {
            log.error("Error al obtener datos de análisis conductual: ", e);
            createEmptyModels();
        }
    }

    private void createEmptyModels() {
        prob3PasosModel = createEmptyBarChartModel();
        velStModel = createEmptyBarChartModel();
        velLtModel = createEmptyBarChartModel();
    }

    private BarChartModel createBarModel(JsonNode dataNode, String label, String bgColor, String borderColor) {
        BarChartModel model = new BarChartModel();
        ChartData data = new ChartData();
        BarChartDataSet barDataSet = new BarChartDataSet();
        barDataSet.setLabel(label);
        
        List<Number> values = new ArrayList<>();
        List<String> labels = new ArrayList<>();
        
        if (dataNode != null && dataNode.has("data") && dataNode.has("labels")) {
            JsonNode valuesNode = dataNode.get("data");
            for (JsonNode v : valuesNode) {
                values.add(v.asDouble());
            }
            JsonNode labelsNode = dataNode.get("labels");
            for (JsonNode l : labelsNode) {
                labels.add(l.asText());
            }
        }
        
        barDataSet.setData(values);
        
        List<String> bgColors = new ArrayList<>();
        bgColors.add(bgColor);
        barDataSet.setBackgroundColor(bgColors);
        
        List<String> borderColors = new ArrayList<>();
        borderColors.add(borderColor);
        barDataSet.setBorderColor(borderColors);
        barDataSet.setBorderWidth(1);
        
        data.addChartDataSet(barDataSet);
        data.setLabels(labels);
        model.setData(data);
        
        // Options
        BarChartOptions options = new BarChartOptions();
        CartesianScales cScales = new CartesianScales();
        CartesianLinearAxes linearAxes = new CartesianLinearAxes();
        linearAxes.setOffset(true);
        cScales.addYAxesData(linearAxes);
        options.setScales(cScales);
        
        model.setOptions(options);
        return model;
    }

    public void onNumeradorChange() {
        log.info("Numerador cambiado a: {}", selectedPair);
        RatioSymbolDto numeradorDto = findDtoByPairName(selectedPair);
        if (numeradorDto == null) {
            return;
        }

        // Cargar las nuevas correlaciones del numerador y retornos de denominadores
        loadCorrelationsForSelectedPair();
        loadDenominatorsReturns();
        loadDenominatorsOptimization();

        // Si el denominador actual es incompatible o es el mismo par, reajustar automáticamente
        if (selectedPair2 == null || selectedPair2.equals(selectedPair)) {
            // Encontrar el primer denominador compatible y diferente al numerador
            for (RatioSymbolDto p : availablePairs) {
                if (!p.getPairName().equals(selectedPair)) {
                    selectedPair2 = p.getPairName();
                    String msg = "Denominador ajustado dinámicamente a " + selectedPair2 + ".";
                    javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                            new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_INFO,
                                    "Alineación de Correlación", msg));
                    break;
                }
            }
        }
        
        onDenominadorChange();
    }

    public void onDenominadorChange() {
        log.info("Selección de Denominador cambiada a: {}. Consultando BD...", selectedPair2);
        fetchUserRatioDetails();
        analyzePair();
    }

    /**
     * DTO para representar un símbolo de ratio cargado desde el backend.
     */
    @Getter
    @Setter
    public static class RatioSymbolDto implements Serializable {
        private static final long serialVersionUID = 1L;
        private String id;

        @com.fasterxml.jackson.annotation.JsonProperty("pair_name")
        private String pairName;

        private String desc;
        private String tipo;
        private Double correlationScore = 0.0;
        private Double totalReturnPct = null;
        private Double netProfit = null;
        private String returnFormatted = "";
    }

    private void createGaussianModel(JsonNode bellCurveNode) {
        gaussianModel = new LineChartModel();
        ChartData data = new ChartData();

        // Dataset 1: Campana de Gauss
        LineChartDataSet bellDataSet = new LineChartDataSet();
        bellDataSet.setLabel("Distribución Normal");
        bellDataSet.setBorderColor("rgba(75, 192, 192, 0.8)");
        bellDataSet.setBackgroundColor("rgba(75, 192, 192, 0.2)");
        bellDataSet.setShowLine(true);
        bellDataSet.setTension(0.4);
        bellDataSet.setPointRadius(0); // Ocultar puntos de la curva
        
        List<Object> bellPoints = new ArrayList<>();
        if (bellCurveNode != null && bellCurveNode.isArray()) {
            for (JsonNode pt : bellCurveNode) {
                bellPoints.add(new NumericPoint(pt.get("x").asDouble(), pt.get("y").asDouble()));
            }
        }
        bellDataSet.setData(bellPoints);
        data.addChartDataSet(bellDataSet);

        // Dataset 2: Par A
        LineChartDataSet pairADataSet = new LineChartDataSet();
        pairADataSet.setLabel("Par A (" + this.selectedPair + ")");
        pairADataSet.setBackgroundColor("rgba(54, 162, 235, 1)");
        pairADataSet.setBorderColor("rgba(54, 162, 235, 1)");
        pairADataSet.setPointRadius(6);
        
        // Calcular Y usando Math para la altura del punto
        double yA = (1.0 / Math.sqrt(2 * Math.PI)) * Math.exp(-0.5 * Math.pow(this.zScoreA, 2));
        List<Object> pointsA = new ArrayList<>();
        pointsA.add(new NumericPoint(this.zScoreA, yA));
        pairADataSet.setData(pointsA);
        data.addChartDataSet(pairADataSet);

        // Dataset 3: Par B
        LineChartDataSet pairBDataSet = new LineChartDataSet();
        pairBDataSet.setLabel("Par B (" + this.selectedPair2 + ")");
        pairBDataSet.setBackgroundColor("rgba(255, 159, 64, 1)");
        pairBDataSet.setBorderColor("rgba(255, 159, 64, 1)");
        pairBDataSet.setPointRadius(6);
        
        double yB = (1.0 / Math.sqrt(2 * Math.PI)) * Math.exp(-0.5 * Math.pow(this.zScoreB, 2));
        List<Object> pointsB = new ArrayList<>();
        pointsB.add(new NumericPoint(this.zScoreB, yB));
        pairBDataSet.setData(pointsB);
        data.addChartDataSet(pairBDataSet);

        gaussianModel.setData(data);

        // Opciones del gráfico
        LineChartOptions options = new LineChartOptions();
        CartesianScales cScales = new CartesianScales();
        CartesianLinearAxes linearAxes = new CartesianLinearAxes();
        linearAxes.setType("linear");
        linearAxes.setPosition("bottom");
        cScales.addXAxesData(linearAxes);
        options.setScales(cScales);

        gaussianModel.setOptions(options);
    }

    public Double getzScoreA() {
        return zScoreA;
    }

    public void setzScoreA(Double zScoreA) {
        this.zScoreA = zScoreA;
    }

    public Double getzScoreB() {
        return zScoreB;
    }

    public void setzScoreB(Double zScoreB) {
        this.zScoreB = zScoreB;
    }

    public Double getzScoreDiff() {
        return zScoreDiff;
    }

    public void setzScoreDiff(Double zScoreDiff) {
        this.zScoreDiff = zScoreDiff;
    }

    public LineChartModel getGaussianModel() {
        if (gaussianModel == null) {
            gaussianModel = createEmptyLineChartModel();
        }
        return gaussianModel;
    }

    public void setGaussianModel(LineChartModel gaussianModel) {
        this.gaussianModel = gaussianModel;
    }

    public BarChartModel getHistogramModel() {
        if (histogramModel == null) {
            histogramModel = createEmptyBarChartModel();
        }
        return histogramModel;
    }

    public void setHistogramModel(BarChartModel histogramModel) {
        this.histogramModel = histogramModel;
    }

    public BarChartModel getProb3PasosModel() {
        if (prob3PasosModel == null) {
            prob3PasosModel = createEmptyBarChartModel();
        }
        return prob3PasosModel;
    }

    public void setProb3PasosModel(BarChartModel prob3PasosModel) {
        this.prob3PasosModel = prob3PasosModel;
    }

    public BarChartModel getVelStModel() {
        if (velStModel == null) {
            velStModel = createEmptyBarChartModel();
        }
        return velStModel;
    }

    public void setVelStModel(BarChartModel velStModel) {
        this.velStModel = velStModel;
    }

    public BarChartModel getVelLtModel() {
        if (velLtModel == null) {
            velLtModel = createEmptyBarChartModel();
        }
        return velLtModel;
    }

    public void setVelLtModel(BarChartModel velLtModel) {
        this.velLtModel = velLtModel;
    }

    public Double getMacdLineLatest() {
        return macdLineLatest;
    }

    public void setMacdLineLatest(Double macdLineLatest) {
        this.macdLineLatest = macdLineLatest;
    }

    public Double getMacdSignalLatest() {
        return macdSignalLatest;
    }

    public void setMacdSignalLatest(Double macdSignalLatest) {
        this.macdSignalLatest = macdSignalLatest;
    }

    public Double getMacdHistLatest() {
        return macdHistLatest;
    }

    public void setMacdHistLatest(Double macdHistLatest) {
        this.macdHistLatest = macdHistLatest;
    }

    public LineChartModel getMacdModel() {
        if (macdModel == null) {
            macdModel = createEmptyLineChartModel();
        }
        return macdModel;
    }

    public void setMacdModel(LineChartModel macdModel) {
        this.macdModel = macdModel;
    }

    private void createMacdModel(JsonNode historyNode) {
        macdModel = createEmptyLineChartModel();
        if (historyNode == null || !historyNode.isArray()) return;

        ChartData data = new ChartData();

        List<Object> macdValues = new ArrayList<>();
        List<Object> signalValues = new ArrayList<>();
        List<Number> histValues = new ArrayList<>();
        List<String> labels = new ArrayList<>();
        List<String> histBgColors = new ArrayList<>();
        List<String> histBorderColors = new ArrayList<>();

        for (JsonNode item : historyNode) {
            String dt = item.has("datetime") ? item.get("datetime").asText() : "";
            labels.add(dt);

            double macd = item.has("macdLine") ? item.get("macdLine").asDouble() : 0.0;
            double signal = item.has("macdSignal") ? item.get("macdSignal").asDouble() : 0.0;
            double hist = item.has("macdHist") ? item.get("macdHist").asDouble() : 0.0;

            macdValues.add(macd);
            signalValues.add(signal);
            histValues.add(hist);

            if (hist >= 0) {
                histBgColors.add("rgba(75, 192, 192, 0.65)");
                histBorderColors.add("rgba(75, 192, 192, 1.0)");
            } else {
                histBgColors.add("rgba(255, 99, 132, 0.65)");
                histBorderColors.add("rgba(255, 99, 132, 1.0)");
            }
        }

        // Dataset 1: Histograma MACD (Barras)
        BarChartDataSet histDataSet = new BarChartDataSet();
        histDataSet.setLabel("Histograma MACD");
        histDataSet.setData(histValues);
        histDataSet.setBackgroundColor(histBgColors);
        histDataSet.setBorderColor(histBorderColors);
        histDataSet.setBorderWidth(1);
        data.addChartDataSet(histDataSet);

        // Dataset 2: Línea MACD (12, 26)
        LineChartDataSet macdDataSet = new LineChartDataSet();
        macdDataSet.setLabel("Línea MACD (12,26)");
        macdDataSet.setData(macdValues);
        macdDataSet.setBorderColor("rgba(54, 162, 235, 1.0)");
        macdDataSet.setBackgroundColor("rgba(54, 162, 235, 0.1)");
        macdDataSet.setPointRadius(1);
        macdDataSet.setFill(false);
        data.addChartDataSet(macdDataSet);

        // Dataset 3: Línea de Señal (9)
        LineChartDataSet signalDataSet = new LineChartDataSet();
        signalDataSet.setLabel("Señal (9)");
        signalDataSet.setData(signalValues);
        signalDataSet.setBorderColor("rgba(255, 159, 64, 1.0)");
        signalDataSet.setBackgroundColor("rgba(255, 159, 64, 0.1)");
        signalDataSet.setPointRadius(1);
        signalDataSet.setFill(false);
        data.addChartDataSet(signalDataSet);

        data.setLabels(labels);

        LineChartOptions options = new LineChartOptions();
        CartesianScales cScales = new CartesianScales();
        CartesianLinearAxes linearAxes = new CartesianLinearAxes();
        linearAxes.setType("linear");
        linearAxes.setOffset(true);
        cScales.addYAxesData(linearAxes);
        options.setScales(cScales);

        macdModel.setData(data);
        macdModel.setOptions(options);
    }

    private void createHistogramModel(JsonNode histogramNode) {
        histogramModel = createEmptyBarChartModel();
        if (histogramNode == null || !histogramNode.isArray()) return;

        ChartData data = new ChartData();

        BarChartDataSet dataSet = new BarChartDataSet();
        dataSet.setLabel("Frecuencia Histórica");

        List<Number> values = new ArrayList<>();
        List<String> labels = new ArrayList<>();
        List<Object> currentMarkerValues = new ArrayList<>();
        List<String> bgColors = new ArrayList<>();
        List<String> borderColors = new ArrayList<>();

        for (JsonNode item : histogramNode) {
            labels.add(item.get("range").asText());
            int count = item.get("count").asInt();
            values.add(count);

            boolean isCurrent = item.has("isCurrent") && item.get("isCurrent").asBoolean();
            if (isCurrent) {
                bgColors.add("rgba(255, 51, 102, 0.8)"); // Rojo para el bloque actual
                borderColors.add("rgba(255, 51, 102, 1.0)");
            } else {
                bgColors.add("rgba(54, 162, 235, 0.65)"); // Azul para los demás
                borderColors.add("rgba(54, 162, 235, 1.0)");
            }
        }

        dataSet.setData(values);
        dataSet.setBackgroundColor(bgColors);
        dataSet.setBorderColor(borderColors);
        dataSet.setBorderWidth(1);

        data.addChartDataSet(dataSet);

        data.setLabels(labels);

        BarChartOptions options = new BarChartOptions();
        CartesianScales cScales = new CartesianScales();
        CartesianLinearAxes linearAxes = new CartesianLinearAxes();
        linearAxes.setType("linear");
        linearAxes.setOffset(true);
        cScales.addYAxesData(linearAxes);
        options.setScales(cScales);

        histogramModel.setData(data);
        histogramModel.setOptions(options);
    }

    public void closeRatioPosition(ActiveCycleSummaryDto cycle) {
        closeRatioPosition(cycle, false);
    }

    public void closeRatioPosition(ActiveCycleSummaryDto cycle, boolean rebalancear) {
        if (isReadOnly()) {
            log.warn("⚠️ Intento de cerrar posiciones bloqueado: Modo solo lectura para otro usuario.");
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_WARN,
                            "Modo Solo Lectura", "No puedes cerrar operaciones de otro usuario."));
            return;
        }
        try {
            Integer accId = this.selectedAccountId;
            if ((accId == null || accId == 0) && userAccountsCombo != null && !userAccountsCombo.isEmpty()) {
                accId = userAccountsCombo.get(0).getIdCuenta();
            }
            if (accId == null || accId == 0) {
                accId = 2; // Fallback default account
            }
            int targetOperar = rebalancear ? 1 : 0;
            log.info("🚀 Enviando solicitud de cierre para setup='{}' en idCuenta={} (operar={})", cycle.getSetup(), accId, targetOperar);
            
            String encodedSetup = java.net.URLEncoder.encode(cycle.getSetup(), java.nio.charset.StandardCharsets.UTF_8);
            String url = backendUrl + "/api/v1/trades/close-ratio/" + accId + "?setup=" + encodedSetup + "&operar=" + targetOperar;
            
            RestTemplate restTemplate = OPTIMIZER_REST_TEMPLATE;
            org.springframework.http.HttpHeaders headers = new org.springframework.http.HttpHeaders();
            headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);
            
            java.util.Map<String, Object> payload = new java.util.HashMap<>();
            payload.put("setup", cycle.getSetup());
            payload.put("operar", targetOperar);
            
            org.springframework.http.HttpEntity<java.util.Map<String, Object>> requestEntity = 
                new org.springframework.http.HttpEntity<>(payload, headers);
                
            org.springframework.http.ResponseEntity<String> response = 
                restTemplate.postForEntity(url, requestEntity, String.class);
                
            log.info("📥 Respuesta de backend close-ratio: status={} body={}", response.getStatusCodeValue(), response.getBody());
            
            if (response.getStatusCode().is2xxSuccessful()) {
                String titleMsg = rebalancear ? "Rebalanceo Exitoso" : "Cierre Exitoso";
                String detailMsg = rebalancear ?
                    "Se cerraron las posiciones de " + cycle.getSetup() + " en Forex/BD y el ratio quedó ACTIVO (operar=1) para nueva entrada balanceada." :
                    "Se cerraron las posiciones de " + cycle.getSetup() + " en Forex/BD y se DESACTIVÓ el ratio (operar=0).";

                javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(
                        javax.faces.application.FacesMessage.SEVERITY_INFO,
                        titleMsg,
                        detailMsg
                    )
                );
                loadAllActiveCycles();
                fetchUserRatioDetails();
                loadUserRatiosList();
                org.primefaces.PrimeFaces.current().ajax().update("aetherForm:mainTabView:leftAccordion", "aetherForm:growl");
            } else {
                log.error("❌ Error devuelto por backend: {}", response.getBody());
                javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(
                        javax.faces.application.FacesMessage.SEVERITY_ERROR,
                        "Error al procesar",
                        response.getBody()
                    )
                );
                org.primefaces.PrimeFaces.current().ajax().update("aetherForm:growl");
            }
        } catch (Exception e) {
            log.error("❌ Excepción en closeRatioPosition: ", e);
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                new javax.faces.application.FacesMessage(
                    javax.faces.application.FacesMessage.SEVERITY_ERROR,
                    "Excepción",
                    e.getMessage()
                )
            );
            org.primefaces.PrimeFaces.current().ajax().update("aetherForm:growl");
        }
    }

    public void closeCoveragePosition(ActiveCycleSummaryDto cycle, String symbol) {
        if (isReadOnly()) {
            log.warn("⚠️ Intento de cerrar cobertura bloqueado: Modo solo lectura.");
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_WARN,
                            "Modo Solo Lectura", "No puedes cerrar operaciones en este modo."));
            return;
        }
        if (cycle == null) return;
        try {
            Integer accId = this.selectedAccountId;
            if ((accId == null || accId == 0) && userAccountsCombo != null && !userAccountsCombo.isEmpty()) {
                accId = userAccountsCombo.get(0).getIdCuenta();
            }
            if (accId == null || accId == 0) {
                accId = 2;
            }

            log.info("🛡️ Solicitando cierre manual de cobertura para setup='{}', symbol='{}' en idCuenta={}", cycle.getSetup(), symbol, accId);
            String encodedSetup = java.net.URLEncoder.encode(cycle.getSetup(), java.nio.charset.StandardCharsets.UTF_8);
            String url = backendUrl + "/api/v1/trades/close-coverage/" + accId + "?setup=" + encodedSetup;
            if (symbol != null && !symbol.trim().isEmpty()) {
                url += "&symbol=" + java.net.URLEncoder.encode(symbol.trim(), java.nio.charset.StandardCharsets.UTF_8);
            }

            RestTemplate restTemplate = SHARED_REST_TEMPLATE;
            org.springframework.http.HttpHeaders headers = new org.springframework.http.HttpHeaders();
            headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);
            org.springframework.http.HttpEntity<String> requestEntity = new org.springframework.http.HttpEntity<>("{}", headers);

            org.springframework.http.ResponseEntity<String> response = restTemplate.postForEntity(url, requestEntity, String.class);
            log.info("📥 Respuesta de backend close-coverage: status={} body={}", response.getStatusCodeValue(), response.getBody());

            if (response.getStatusCode().is2xxSuccessful()) {
                javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(
                        javax.faces.application.FacesMessage.SEVERITY_INFO,
                        "Cobertura Cerrada",
                        "La cobertura " + (symbol != null ? symbol : "") + " de " + cycle.getSetup() + " fue liquidada exitosamente."
                    )
                );
                loadUserRatiosList();
                loadAllActiveCycles();
                fetchUserRatioDetails();
                org.primefaces.PrimeFaces.current().ajax().update("aetherForm:mainTabView:leftAccordion", "aetherForm:growl", "aetherForm:chartPanel");
            } else {
                log.error("❌ Error backend close-coverage: {}", response.getBody());
                javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(
                        javax.faces.application.FacesMessage.SEVERITY_ERROR,
                        "Error al Cerrar Cobertura",
                        response.getBody()
                    )
                );
                org.primefaces.PrimeFaces.current().ajax().update("aetherForm:growl");
            }
        } catch (org.springframework.web.client.HttpStatusCodeException ex) {
            String errorMsg = "Rechazo del bróker al procesar orden de cobertura.";
            try {
                com.fasterxml.jackson.databind.JsonNode errNode = new com.fasterxml.jackson.databind.ObjectMapper().readTree(ex.getResponseBodyAsString());
                if (errNode.has("detail")) {
                    errorMsg = errNode.get("detail").asText();
                } else if (errNode.has("message")) {
                    errorMsg = errNode.get("message").asText();
                }
            } catch (Exception parseEx) {
                errorMsg = ex.getResponseBodyAsString();
            }
            log.warn("⚠️ Rechazo al cerrar cobertura: {}", errorMsg);
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                new javax.faces.application.FacesMessage(
                    javax.faces.application.FacesMessage.SEVERITY_WARN,
                    "Cierre de Cobertura Rechazado",
                    errorMsg
                )
            );
            org.primefaces.PrimeFaces.current().ajax().update("aetherForm:growl");
        } catch (Exception e) {
            log.error("❌ Excepción en closeCoveragePosition: ", e);
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                new javax.faces.application.FacesMessage(
                    javax.faces.application.FacesMessage.SEVERITY_ERROR,
                    "Excepción al Cerrar Cobertura",
                    e.getMessage()
                )
            );
            org.primefaces.PrimeFaces.current().ajax().update("aetherForm:growl");
        }
    }

    // =========================================================================
    // MODAL DE HECHOS DEL RATIO (OPERACIONES POR PAR Y FECHA)
    // =========================================================================
    private String ratioHechosSetup = "";
    private String ratioHechosPairA = "";
    private String ratioHechosPairB = "";
    private List<RealTradeItemDto> ratioHechosListAll = new ArrayList<>();
    private List<RealTradeItemDto> ratioHechosList = new ArrayList<>();
    private String ratioHechosFilter = "ALL";
    private int ratioHechosOpenCount = 0;
    private int ratioHechosClosedCount = 0;
    private double ratioHechosTotalMargin = 0.0;
    private double ratioHechosTotalPnl = 0.0;
    private double ratioHechosPnlOpen = 0.0;
    private double ratioHechosPnlClosed = 0.0;
    private double ratioHechosSizeA = 0.0;
    private double ratioHechosSizeB = 0.0;
    private double ratioHechosPnlA = 0.0;
    private double ratioHechosPnlB = 0.0;
    private double ratioHechosMarginA = 0.0;
    private double ratioHechosMarginB = 0.0;
    private String ratioHechosDirA = "";
    private String ratioHechosDirB = "";
    private String ratioHechosFirstEntry = "";
    private String ratioHechosLastEntry = "";

    public String getRatioHechosSetup() { return ratioHechosSetup; }
    public void setRatioHechosSetup(String ratioHechosSetup) { this.ratioHechosSetup = ratioHechosSetup; }
    public String getRatioHechosPairA() { return ratioHechosPairA; }
    public void setRatioHechosPairA(String ratioHechosPairA) { this.ratioHechosPairA = ratioHechosPairA; }
    public String getRatioHechosPairB() { return ratioHechosPairB; }
    public void setRatioHechosPairB(String ratioHechosPairB) { this.ratioHechosPairB = ratioHechosPairB; }
    public List<RealTradeItemDto> getRatioHechosListAll() { return ratioHechosListAll; }
    public void setRatioHechosListAll(List<RealTradeItemDto> ratioHechosListAll) { this.ratioHechosListAll = ratioHechosListAll; }
    public List<RealTradeItemDto> getRatioHechosList() { return ratioHechosList; }
    public void setRatioHechosList(List<RealTradeItemDto> ratioHechosList) { this.ratioHechosList = ratioHechosList; }
    public String getRatioHechosFilter() { return ratioHechosFilter; }
    public void setRatioHechosFilter(String ratioHechosFilter) { this.ratioHechosFilter = ratioHechosFilter; }
    public int getRatioHechosOpenCount() { return ratioHechosOpenCount; }
    public void setRatioHechosOpenCount(int ratioHechosOpenCount) { this.ratioHechosOpenCount = ratioHechosOpenCount; }
    public int getRatioHechosClosedCount() { return ratioHechosClosedCount; }
    public void setRatioHechosClosedCount(int ratioHechosClosedCount) { this.ratioHechosClosedCount = ratioHechosClosedCount; }
    public double getRatioHechosTotalMargin() { return ratioHechosTotalMargin; }
    public void setRatioHechosTotalMargin(double ratioHechosTotalMargin) { this.ratioHechosTotalMargin = ratioHechosTotalMargin; }
    public double getRatioHechosTotalPnl() { return ratioHechosTotalPnl; }
    public void setRatioHechosTotalPnl(double ratioHechosTotalPnl) { this.ratioHechosTotalPnl = ratioHechosTotalPnl; }
    public double getRatioHechosPnlOpen() { return ratioHechosPnlOpen; }
    public void setRatioHechosPnlOpen(double ratioHechosPnlOpen) { this.ratioHechosPnlOpen = ratioHechosPnlOpen; }
    public double getRatioHechosPnlClosed() { return ratioHechosPnlClosed; }
    public void setRatioHechosPnlClosed(double ratioHechosPnlClosed) { this.ratioHechosPnlClosed = ratioHechosPnlClosed; }
    public double getRatioHechosSizeA() { return ratioHechosSizeA; }
    public void setRatioHechosSizeA(double ratioHechosSizeA) { this.ratioHechosSizeA = ratioHechosSizeA; }
    public double getRatioHechosSizeB() { return ratioHechosSizeB; }
    public void setRatioHechosSizeB(double ratioHechosSizeB) { this.ratioHechosSizeB = ratioHechosSizeB; }
    public String getRatioHechosFirstEntry() { return ratioHechosFirstEntry; }
    public void setRatioHechosFirstEntry(String ratioHechosFirstEntry) { this.ratioHechosFirstEntry = ratioHechosFirstEntry; }
    public String getRatioHechosLastEntry() { return ratioHechosLastEntry; }
    public void setRatioHechosLastEntry(String ratioHechosLastEntry) { this.ratioHechosLastEntry = ratioHechosLastEntry; }

    public double getRatioHechosPnlA() { return ratioHechosPnlA; }
    public double getRatioHechosPnlB() { return ratioHechosPnlB; }
    public double getRatioHechosMarginA() { return ratioHechosMarginA; }
    public double getRatioHechosMarginB() { return ratioHechosMarginB; }
    public String getRatioHechosDirA() { return ratioHechosDirA; }
    public String getRatioHechosDirB() { return ratioHechosDirB; }

    public boolean isRatioHechosBuyA() {
        return ratioHechosDirA != null && (ratioHechosDirA.toUpperCase().contains("BUY") || ratioHechosDirA.toUpperCase().contains("LARG"));
    }
    public boolean isRatioHechosBuyB() {
        return ratioHechosDirB != null && (ratioHechosDirB.toUpperCase().contains("BUY") || ratioHechosDirB.toUpperCase().contains("LARG"));
    }

    public String getRatioHechosDirLabelA() {
        return isRatioHechosBuyA() ? "COMPRA" : "VENTA";
    }
    public String getRatioHechosDirLabelB() {
        return isRatioHechosBuyB() ? "COMPRA" : "VENTA";
    }

    public String getRatioHechosDirColorA() {
        return isRatioHechosBuyA() ? "#15803d" : "#dc2626";
    }
    public String getRatioHechosDirColorB() {
        return isRatioHechosBuyB() ? "#15803d" : "#dc2626";
    }

    public String getRatioHechosPnlColorA() {
        return ratioHechosPnlA >= 0 ? "#15803d" : "#dc2626";
    }
    public String getRatioHechosPnlColorB() {
        return ratioHechosPnlB >= 0 ? "#15803d" : "#dc2626";
    }

    public String getFormattedRatioHechosTotalPnl() {
        return String.format(java.util.Locale.US, "%s$%,.2f", (ratioHechosTotalPnl >= 0 ? "+" : ""), ratioHechosTotalPnl);
    }
    public String getFormattedRatioHechosPnlOpen() {
        return String.format(java.util.Locale.US, "%s$%,.2f", (ratioHechosPnlOpen >= 0 ? "+" : ""), ratioHechosPnlOpen);
    }
    public String getFormattedRatioHechosTotalMargin() {
        return String.format(java.util.Locale.US, "$%,.2f", ratioHechosTotalMargin);
    }
    public String getFormattedRatioHechosSizeA() {
        return String.format(java.util.Locale.US, "%,.0f", ratioHechosSizeA);
    }
    public String getFormattedRatioHechosSizeB() {
        return String.format(java.util.Locale.US, "%,.0f", ratioHechosSizeB);
    }
    public String getFormattedRatioHechosSizeTotal() {
        return String.format(java.util.Locale.US, "%,.0f", (ratioHechosSizeA + ratioHechosSizeB));
    }
    public String getFormattedRatioHechosPnlA() {
        return String.format(java.util.Locale.US, "%s$%,.2f", (ratioHechosPnlA >= 0 ? "+" : ""), ratioHechosPnlA);
    }
    public String getFormattedRatioHechosPnlB() {
        return String.format(java.util.Locale.US, "%s$%,.2f", (ratioHechosPnlB >= 0 ? "+" : ""), ratioHechosPnlB);
    }
    public String getFormattedRatioHechosMarginA() {
        return String.format(java.util.Locale.US, "$%,.2f", ratioHechosMarginA);
    }
    public String getFormattedRatioHechosMarginB() {
        return String.format(java.util.Locale.US, "$%,.2f", ratioHechosMarginB);
    }
    public String getRatioHechosPnlColor() {
        return ratioHechosTotalPnl >= 0 ? "#15803d" : "#dc2626";
    }

    public void calculateRatioHechosMetrics() {
        // Métricas ya consolidadas dentro de filterRatioHechos
    }

    public void openRatioHechosModal(String setup) {
        if (setup == null || setup.trim().isEmpty()) {
            setup = (selectedPair != null ? selectedPair : "") + " - " + (selectedPair2 != null ? selectedPair2 : "");
        }
        this.ratioHechosSetup = setup.trim();
        this.ratioHechosFilter = "ALL";
        this.ratioHechosListAll.clear();
        this.ratioHechosList.clear();
        this.ratioHechosOpenCount = 0;
        this.ratioHechosClosedCount = 0;
        this.ratioHechosTotalMargin = 0.0;
        this.ratioHechosTotalPnl = 0.0;
        this.ratioHechosPnlOpen = 0.0;
        this.ratioHechosPnlClosed = 0.0;
        this.ratioHechosSizeA = 0.0;
        this.ratioHechosSizeB = 0.0;
        this.ratioHechosPairA = "";
        this.ratioHechosPairB = "";

        Integer accId = selectedAccountId;
        if (accId == null) {
            log.warn("⚠️ No hay cuenta seleccionada para consultar hechos del ratio {}", setup);
            return;
        }
        try {
            RestTemplate restTemplate = SHARED_REST_TEMPLATE;
            ObjectMapper mapper = SHARED_MAPPER;
            String encodedSetup = java.net.URLEncoder.encode(this.ratioHechosSetup, "UTF-8");
            String url = backendUrl + "/api/v1/trades/hechos-ratio/" + accId + "?setup=" + encodedSetup;
            String responseStr = restTemplate.getForObject(url, String.class);
            if (responseStr != null && !responseStr.trim().isEmpty()) {
                JsonNode root = mapper.readTree(responseStr);
                if (root.has("summary")) {
                    JsonNode sNode = root.get("summary");
                    this.ratioHechosPairA = sNode.path("pairA").asText("");
                    this.ratioHechosPairB = sNode.path("pairB").asText("");
                    this.ratioHechosOpenCount = sNode.path("openHechos").asInt(0);
                    this.ratioHechosClosedCount = sNode.path("closedHechos").asInt(0);
                    this.ratioHechosTotalMargin = sNode.path("totalMargin").asDouble(0.0);
                    this.ratioHechosTotalPnl = sNode.path("totalPnl").asDouble(0.0);
                    this.ratioHechosPnlOpen = sNode.path("pnlOpen").asDouble(0.0);
                    this.ratioHechosPnlClosed = sNode.path("pnlClosed").asDouble(0.0);
                    this.ratioHechosSizeA = sNode.path("totalSizeA").asDouble(0.0);
                    this.ratioHechosSizeB = sNode.path("totalSizeB").asDouble(0.0);
                    this.ratioHechosFirstEntry = sNode.path("firstEntryDate").asText("");
                    this.ratioHechosLastEntry = sNode.path("lastEntryDate").asText("");
                }
                if (root.has("hechos") && root.get("hechos").isArray()) {
                    for (JsonNode tn : root.get("hechos")) {
                        RealTradeItemDto item = new RealTradeItemDto();
                        item.setIdTrade(tn.path("idTrade").asInt());
                        item.setIdCuenta(tn.path("idCuenta").asInt());
                        item.setStrategy(tn.path("strategy").asText(""));
                        item.setSetup(tn.path("setup").asText(""));
                        item.setSymbol(tn.path("symbol").asText(""));
                        item.setStatus(tn.path("status").asText("OPEN"));
                        item.setDirection(tn.path("direction").asText(""));
                        item.setIntervalo(tn.path("intervalo").asText(""));
                        item.setSize(tn.path("size").asDouble(0.0));
                        if (!tn.path("entryPrice").isNull()) item.setEntryPrice(tn.path("entryPrice").asDouble());
                        if (!tn.path("exitPrice").isNull()) item.setExitPrice(tn.path("exitPrice").asDouble());
                        if (!tn.path("currentPrice").isNull()) item.setCurrentPrice(tn.path("currentPrice").asDouble());
                        item.setMarginUsed(tn.path("marginUsed").asDouble(0.0));
                        item.setPnl(tn.path("pnl").asDouble(0.0));
                        item.setCommission(tn.path("commission").asDouble(0.0));
                        item.setNetPnl(tn.path("netPnl").asDouble(0.0));
                        item.setTicketId(tn.path("ticketId").asText(""));
                        item.setOpenTime(tn.path("openTime").asText(""));
                        item.setCloseTime(tn.path("closeTime").asText(""));
                        item.setWin(tn.path("isWin").asBoolean(true));
                        if (tn.has("isCobertura")) item.setIsCobertura(tn.path("isCobertura").asBoolean(false));
                        ratioHechosListAll.add(item);
                    }
                }
                filterRatioHechos("OPEN");
                log.info("Cargados {} hechos para el ratio {} en idCuenta {}", ratioHechosListAll.size(), this.ratioHechosSetup, accId);
            }
        } catch (Exception e) {
            log.error("Error al cargar hechos del ratio {}: {}", setup, e.getMessage());
        }
    }

    private String calculateRatioHechosElapsedTime(List<RealTradeItemDto> trades, String fallbackIntervalo) {
        if (trades == null || trades.isEmpty()) return "—";

        java.text.SimpleDateFormat sdf = new java.text.SimpleDateFormat("yyyy-MM-dd HH:mm:ss");
        java.text.SimpleDateFormat sdfShort = new java.text.SimpleDateFormat("yyyy-MM-dd");

        java.util.Date earliest = null;
        String detectedIntervalo = fallbackIntervalo;

        for (RealTradeItemDto t : trades) {
            if (t.isSubtotal()) continue;
            if ((detectedIntervalo == null || detectedIntervalo.trim().isEmpty()) && t.getIntervalo() != null && !t.getIntervalo().trim().isEmpty()) {
                detectedIntervalo = t.getIntervalo().trim();
            }
            if (t.getOpenTime() != null && !t.getOpenTime().trim().isEmpty()) {
                try {
                    String ot = t.getOpenTime().trim();
                    java.util.Date d = null;
                    if (ot.length() >= 19) {
                        d = sdf.parse(ot);
                    } else if (ot.length() >= 10) {
                        d = sdfShort.parse(ot.substring(0, 10));
                    }
                    if (d != null) {
                        if (earliest == null || d.before(earliest)) {
                            earliest = d;
                        }
                    }
                } catch (Exception ignored) {}
            }
        }

        if (earliest == null) return "—";

        long diffMillis = System.currentTimeMillis() - earliest.getTime();
        if (diffMillis < 0) diffMillis = 0;

        boolean isDaily = false;
        if (detectedIntervalo != null) {
            String iv = detectedIntervalo.toLowerCase().trim();
            if (iv.contains("d") || iv.contains("day") || iv.contains("month") || iv.contains("week") || iv.contains("1d")) {
                isDaily = true;
            }
        } else if (this.timeframe != null) {
            String tf = this.timeframe.toLowerCase().trim();
            if (tf.contains("d") || tf.contains("day") || tf.contains("month") || tf.contains("week") || tf.contains("1d")) {
                isDaily = true;
            }
        }

        if (isDaily) {
            long days = diffMillis / (1000L * 60 * 60 * 24);
            if (days <= 0) return "1 día";
            return days + (days == 1 ? " día" : " días");
        } else {
            long hours = diffMillis / (1000L * 60 * 60);
            if (hours <= 0) return "1 hora";
            return hours + (hours == 1 ? " hora" : " horas");
        }
    }


    // ==========================================
    // --- Balance General Global Logic ---
    // ==========================================
    private GlobalBalanceSummaryDto globalBalanceSummary = new GlobalBalanceSummaryDto();
    private List<GlobalParGroupDto> globalTotalesPorPar = new ArrayList<>();

    public GlobalBalanceSummaryDto getGlobalBalanceSummary() { return globalBalanceSummary; }
    public void setGlobalBalanceSummary(GlobalBalanceSummaryDto globalBalanceSummary) { this.globalBalanceSummary = globalBalanceSummary; }
    public List<GlobalParGroupDto> getGlobalTotalesPorPar() { return globalTotalesPorPar; }
    public void setGlobalTotalesPorPar(List<GlobalParGroupDto> globalTotalesPorPar) { this.globalTotalesPorPar = globalTotalesPorPar; }

    public void loadBalanceGeneralGlobal() {
        try {
            Integer targetUserId = null;
            if (securityBean != null) {
                if (securityBean.isAdmin()) {
                    // Si es administrador, usar el usuario seleccionado en el combo usuarioSelector
                    targetUserId = securityBean.getSelectedUserId() != null 
                                   ? securityBean.getSelectedUserId() 
                                   : securityBean.getIdUsuario();
                } else {
                    // Si es usuario normal, usar estrictamente su propio idUsuario
                    targetUserId = securityBean.getIdUsuario();
                }
            }
            // Limpiar datos previos
            this.globalBalanceSummary = new GlobalBalanceSummaryDto();
            this.globalTotalesPorPar = new ArrayList<>();

            String url = backendUrl + "/api/v1/trades/balance-global" + (targetUserId != null ? "?idUsuario=" + targetUserId : "");
            log.info("Cargando Balance General Global para idUsuario={} desde {}", targetUserId, url);
            RestTemplate restTemplate = SHARED_REST_TEMPLATE;
            String responseStr = restTemplate.getForObject(url, String.class);
            if (responseStr != null && !responseStr.isEmpty()) {
                ObjectMapper mapper = SHARED_MAPPER;
                JsonNode root = mapper.readTree(responseStr);

                JsonNode sNode = root.path("summary");
                if (!sNode.isMissingNode()) {
                    this.globalBalanceSummary.setDisponible(sNode.path("disponible").asDouble(0.0));
                    this.globalBalanceSummary.setBalance(sNode.path("balance").asDouble(0.0));
                    this.globalBalanceSummary.setPnl(sNode.path("pnl").asDouble(0.0));
                    this.globalBalanceSummary.setPorcentajeMargen(sNode.path("porcentajeMargen").asDouble(0.0));
                    this.globalBalanceSummary.setMargen(sNode.path("margen").asDouble(0.0));
                }

                List<GlobalParGroupDto> groups = new ArrayList<>();
                JsonNode tNode = root.path("totalesPorPar");
                if (tNode.isArray()) {
                    for (JsonNode g : tNode) {
                        GlobalParGroupDto group = new GlobalParGroupDto();
                        group.setId(g.path("id").asText(""));
                        group.setPar(g.path("par").asText(""));
                        group.setEstrategia(g.path("estrategia").asText("—"));
                        group.setDireccion(g.path("direccion").asText(""));
                        group.setCantidad(g.path("cantidad").asDouble(0.0));
                        group.setPnlNoRealizado(g.path("pnlNoRealizado").asDouble(0.0));
                        group.setPxApertura(g.path("pxApertura").asDouble(0.0));
                        group.setPxActual(g.path("pxActual").asDouble(0.0));
                        group.setMargen(g.path("margen").asDouble(0.0));

                        List<GlobalTicketDetailDto> tickets = new ArrayList<>();
                        JsonNode tks = g.path("tickets");
                        if (tks.isArray()) {
                            for (JsonNode tk : tks) {
                                GlobalTicketDetailDto st = new GlobalTicketDetailDto();
                                st.setIdTrade(tk.path("idTrade").asInt(0));
                                st.setCuenta(tk.path("cuenta").asText(""));
                                st.setIdCuenta(tk.path("idCuenta").asInt(0));
                                st.setEstrategia(tk.path("estrategia").asText("—"));
                                st.setSetup(tk.path("setup").asText("—"));
                                st.setTicketId(tk.path("ticketId").asText("—"));
                                st.setPar(tk.path("par").asText(""));
                                st.setDireccion(tk.path("direccion").asText(""));
                                st.setCantidad(tk.path("cantidad").asDouble(0.0));
                                st.setPnlNoRealizado(tk.path("pnlNoRealizado").asDouble(0.0));
                                st.setPxApertura(tk.path("pxApertura").asDouble(0.0));
                                st.setPxActual(tk.path("pxActual").asDouble(0.0));
                                st.setMargen(tk.path("margen").asDouble(0.0));
                                tickets.add(st);
                            }
                        }
                        group.setTickets(tickets);
                        groups.add(group);
                    }
                }
                this.globalTotalesPorPar = groups;
                log.info("Balance General Global cargado exitosamente: {} grupos de pares", groups.size());
            }
        } catch (Exception e) {
            log.error("Error al cargar Balance General Global: {}", e.getMessage(), e);
        }
    }

    public void filterRatioHechos(String filter) {
        this.ratioHechosFilter = (filter != null && !filter.trim().isEmpty()) ? filter : "OPEN";
        this.ratioHechosList.clear();

        List<RealTradeItemDto> rawList = new ArrayList<>();
        if ("CLOSED".equalsIgnoreCase(this.ratioHechosFilter)) {
            for (RealTradeItemDto t : ratioHechosListAll) {
                if (!t.isOpen() && !t.isSubtotal()) rawList.add(t);
            }
        } else if ("ALL".equalsIgnoreCase(this.ratioHechosFilter)) {
            for (RealTradeItemDto t : ratioHechosListAll) {
                if (!t.isSubtotal()) rawList.add(t);
            }
        } else {
            for (RealTradeItemDto t : ratioHechosListAll) {
                if (t.isOpen() && !t.isSubtotal()) rawList.add(t);
            }
        }

        this.ratioHechosTotalPnl = 0.0;
        this.ratioHechosTotalMargin = 0.0;
        this.ratioHechosSizeA = 0.0;
        this.ratioHechosSizeB = 0.0;
        this.ratioHechosPnlA = 0.0;
        this.ratioHechosPnlB = 0.0;
        this.ratioHechosMarginA = 0.0;
        this.ratioHechosMarginB = 0.0;
        this.ratioHechosDirA = "";
        this.ratioHechosDirB = "";
        this.ratioHechosOpenCount = 0;

        List<RealTradeItemDto> listA = new ArrayList<>();
        List<RealTradeItemDto> listB = new ArrayList<>();

        for (RealTradeItemDto t : rawList) {
            this.ratioHechosOpenCount++;
            double p = t.getPnl();
            double m = t.getMarginUsed();
            double s = t.getSize();
            this.ratioHechosTotalPnl += p;
            this.ratioHechosTotalMargin += m;

            String sym = (t.getSymbol() != null ? t.getSymbol().trim() : "");
            if (sym.equalsIgnoreCase(this.ratioHechosPairA)) {
                listA.add(t);
                this.ratioHechosSizeA += s;
                this.ratioHechosPnlA += p;
                this.ratioHechosMarginA += m;
                if (this.ratioHechosDirA.isEmpty() && t.getDirection() != null) {
                    this.ratioHechosDirA = t.getDirection();
                }
            } else {
                listB.add(t);
                this.ratioHechosSizeB += s;
                this.ratioHechosPnlB += p;
                this.ratioHechosMarginB += m;
                if (this.ratioHechosDirB.isEmpty() && t.getDirection() != null) {
                    this.ratioHechosDirB = t.getDirection();
                }
            }
        }

        String elapsedA = calculateRatioHechosElapsedTime(listA, null);
        String elapsedB = calculateRatioHechosElapsedTime(listB, null);
        String elapsedTotal = calculateRatioHechosElapsedTime(rawList, null);

        // Subtotales insertados directamente DENTRO de la tabla
        // 1. Operaciones de Pata A
        this.ratioHechosList.addAll(listA);
        if (!listA.isEmpty()) {
            RealTradeItemDto subA = new RealTradeItemDto();
            subA.setIsSubtotal(true);
            subA.setStrategy("SUBTOTAL_A");
            subA.setTicketId("SUBTOTAL");
            subA.setSymbol("");
            subA.setDirection("");
            subA.setOpenTime(elapsedA);
            subA.setSize(this.ratioHechosSizeA);
            subA.setMarginUsed(this.ratioHechosMarginA);
            subA.setPnl(this.ratioHechosPnlA);
            subA.setNetPnl(this.ratioHechosPnlA);
            this.ratioHechosList.add(subA);
        }

        // 2. Operaciones de Pata B
        this.ratioHechosList.addAll(listB);
        if (!listB.isEmpty()) {
            RealTradeItemDto subB = new RealTradeItemDto();
            subB.setIsSubtotal(true);
            subB.setStrategy("SUBTOTAL_B");
            subB.setTicketId("SUBTOTAL");
            subB.setSymbol("");
            subB.setDirection("");
            subB.setOpenTime(elapsedB);
            subB.setSize(this.ratioHechosSizeB);
            subB.setMarginUsed(this.ratioHechosMarginB);
            subB.setPnl(this.ratioHechosPnlB);
            subB.setNetPnl(this.ratioHechosPnlB);
            this.ratioHechosList.add(subB);
        }

        // 3. Fila de Total General Consolidado
        if (!rawList.isEmpty()) {
            RealTradeItemDto totalRow = new RealTradeItemDto();
            totalRow.setIsSubtotal(true);
            totalRow.setStrategy("TOTAL");
            totalRow.setTicketId("TOTAL");
            totalRow.setSymbol("");
            totalRow.setDirection("");
            totalRow.setOpenTime(elapsedTotal);
            totalRow.setSize(this.ratioHechosSizeA + this.ratioHechosSizeB);
            totalRow.setMarginUsed(this.ratioHechosTotalMargin);
            totalRow.setPnl(this.ratioHechosTotalPnl);
            totalRow.setNetPnl(this.ratioHechosTotalPnl);
            this.ratioHechosList.add(totalRow);
        }
    }

    private Integer currentRatioId = null;

    public Integer getCurrentRatioId() {
        if (!this.ratioExistsInDb) {
            return null;
        }
        if (this.currentRatioId != null && this.currentRatioId > 0) {
            return this.currentRatioId;
        }
        if (this.selectedUserRatio != null && this.selectedUserRatio.getId() != null && this.selectedUserRatio.getId() > 0) {
            return this.selectedUserRatio.getId();
        }
        return null;
    }

    public void setCurrentRatioId(Integer currentRatioId) {
        this.currentRatioId = currentRatioId;
    }

    public String getCalibrationTabTitle() {
        Integer rId = getCurrentRatioId();
        String base = (rId != null && rId > 0) ? ("2. Calibración " + rId) : "2. Calibración";
        ActiveCycleSummaryDto summary = getActiveCycleSummary();
        if (summary != null && summary.isHasActiveCycle()) {
            return base + " (" + summary.getRetSign() + summary.getFormattedReturnPct() + "%)";
        }
        return base;
    }

    private String ratioCreatedAt = "";
    private String calibStartDateStr = "";

    public String getRatioCreatedAt() {
        if (selectedUserRatio != null && selectedUserRatio.getCreatedAt() != null && !selectedUserRatio.getCreatedAt().trim().isEmpty()) {
            return selectedUserRatio.getCreatedAt().replace("T", " ").trim();
        }
        return this.ratioCreatedAt != null ? this.ratioCreatedAt : "";
    }

    public void setRatioCreatedAt(String ratioCreatedAt) {
        this.ratioCreatedAt = ratioCreatedAt;
    }

    public String getCalibStartDateStr() {
        if (this.startDate != null) {
            boolean isIntradayTf = (timeframe != null && (timeframe.equalsIgnoreCase("1h") || timeframe.equalsIgnoreCase("4h") || timeframe.equalsIgnoreCase("15min") || timeframe.equalsIgnoreCase("30min") || timeframe.equalsIgnoreCase("5min")));
            java.text.SimpleDateFormat sdf = isIntradayTf
                    ? new java.text.SimpleDateFormat("yyyy-MM-dd HH:mm:ss")
                    : new java.text.SimpleDateFormat("yyyy-MM-dd");
            return sdf.format(this.startDate);
        }
        return this.calibStartDateStr != null ? this.calibStartDateStr : "";
    }

    public void setCalibStartDateStr(String calibStartDateStr) {
        this.calibStartDateStr = calibStartDateStr;
    }

    public boolean isRatioEditBlocked() {
        if (isReadOnly()) {
            return true;
        }
        return this.hasActiveTradesInDb;
    }

    public boolean getRatioEditBlocked() {
        return isRatioEditBlocked();
    }

    // =========================================================================
    // ESTRATEGIA CART (Canal Adaptativo de Ruido por Tendencia) - 1 SOLO PAR
    // =========================================================================
    private String activeStrategy = "RATIOS"; // "RATIOS" o "CART"
    private int activeCartTabIndex = 0;
    private String activeCartAccordionIndex = "0";

    private List<UserRatioDto> userCartList = new ArrayList<>();
    private UserRatioDto selectedUserCart = null;
    private Integer currentCartId = null;
    private boolean cartExistsInDb = false;
    private boolean cartHasActiveTradesInDb = false;

    private String selectedCartPair = "EUR/USD";
    private String cartTimeframe = "1min";
    private Integer cartDaysBack = 180;
    private Integer cartSmaPeriod = 2;
    private Integer cartCarWindow = 20;
    private Integer cartEmaSugerida = 20;
    private Double cartCarMultiplier = 1.0;
    private boolean cartOperar = true;
    private String cartAccionCierre = "Continua";
    private boolean cartFiltroHorario = true;
    private String cartHoraInicio = "08:00";
    private String cartHoraFin = "16:00";
    private boolean cartUsarTSL = true;
    private boolean cartEsperarCierreVela = false;
    private boolean cartSalirBreakeven = false;
    private String cartOptimalHoraInicio = "08:00";
    private String cartOptimalHoraFin = "16:00";
    private String cartOptimalHoursLabel = "08:00 - 16:00 CST (Sesión recomendada)";
    private Double cartOptimalWinRate = null;
    private Double cartOptimalReturnPct = null;
    private List<String> availableHours = null;
    private java.util.Date cartStartDate = new java.util.Date(System.currentTimeMillis() - 7L * 24 * 3600 * 1000);
    private java.util.Date cartEndDate = new java.util.Date();

    private String cartHistoryJson = "[]";
    private String cartBtHistoryJson = "[]";
    private String cartBtTradesJson = "[]";
    private String cartBtEquityCurveJson = "[]";
    private List<SignalTradeDto> cartBtTradesList = new ArrayList<>();
    private SignalBacktestMetricsDto cartBtMetrics = new SignalBacktestMetricsDto();
    private String cartBtStartDate = "-";
    private String cartBtEndDate = "-";
    private Integer cartBtTotalBars = 0;
    private Integer cartBtTotalDays = 0;
    private Integer cartBtTotalCycles = 0;
    private Double cartBtAvgCycleHours = 0.0;
    private Double cartBtInitialCapital = 1000.0;
    private Double cartBtAllocationPct = 1.0;

    private List<RealTradeItemDto> cartRealTradesList = new ArrayList<>();
    private RealTradesSummaryDto cartRealTradesSummary = new RealTradesSummaryDto();
    private String cartRealTradesEquityCurveJson = "[]";
    private String cartRealTradesJson = "[]";
    private java.util.Date cartRealTradesStartDate = new java.util.Date(System.currentTimeMillis() - 7L * 24 * 3600 * 1000);
    private java.util.Date cartRealTradesEndDate = new java.util.Date();

    private List<ActiveCycleSummaryDto> cartActiveCycles = new ArrayList<>();
    private ActiveCycleSummaryDto cartActiveCycleSummary = new ActiveCycleSummaryDto();

    // =========================================================================
    // ESTRATEGIA SNIPER (Smart Order Block, Momentum & ML Precision) - 1 SOLO PAR
    // =========================================================================
    private int activeSniperTabIndex = 0;
    private String activeSniperAccordionIndex = "0";

    private List<UserRatioDto> userSniperList = new ArrayList<>();
    private UserRatioDto selectedUserSniper = null;
    private Integer currentSniperId = null;
    private boolean sniperExistsInDb = false;
    private boolean sniperHasActiveTradesInDb = false;

    private String selectedSniperPair = "EUR/USD";
    private String sniperTimeframe = "15min";
    private Integer sniperDaysBack = 180;
    private Double sniperMinConfidence = 75.0;
    private Double sniperMinRr = 1.2;
    private Double sniperMaxRr = 1.5;
    private boolean sniperOperar = true;
    private String sniperAccionCierre = "Continua";
    private String sniperTipoCierre = "Estructural";
    private boolean sniperUsarBreakEven = true;
    private boolean sniperUsarTSL = false;
    private boolean sniperFiltroHorario = true;
    private String sniperHoraInicio = "08:00";
    private String sniperHoraFin = "16:00";
    private String sniperHoraInicio2 = "";
    private String sniperHoraFin2 = "";
    private Double sniperMultiplicadorRiesgo = 1.0;

    private String sniperHistoryJson = "[]";
    private String sniperActiveTradesJson = "[]";
    private String sniperActiveCycleSummaryJson = "{}";
    private List<ActiveCycleSummaryDto> sniperActiveCycles = new ArrayList<>();
    private ActiveCycleSummaryDto sniperActiveCycleSummary = new ActiveCycleSummaryDto();

    private List<RealTradeItemDto> sniperRealTradesList = new ArrayList<>();
    private RealTradesSummaryDto sniperRealTradesSummary = new RealTradesSummaryDto();
    private String sniperRealTradesEquityCurveJson = "[]";
    private String sniperRealTradesJson = "[]";
    private java.util.Date sniperRealTradesStartDate = new java.util.Date(System.currentTimeMillis() - 7L * 24 * 3600 * 1000);
    private java.util.Date sniperRealTradesEndDate = new java.util.Date();

    // SNIPER Backtest fields
    private String sniperBtHistoryJson = "[]";
    private String sniperBtTradesJson = "[]";
    private String sniperBtEquityCurveJson = "[]";
    private List<SignalTradeDto> sniperBtTradesList = new ArrayList<>();
    private SignalBacktestMetricsDto sniperBtMetrics = new SignalBacktestMetricsDto();
    private String sniperBtStartDate = "-";
    private String sniperBtEndDate = "-";
    private Integer sniperBtTotalBars = 0;
    private Integer sniperBtTotalDays = 0;
    private Double sniperBtInitialCapital = 1000.0;
    private Double sniperBtAllocationPct = 1.0;

    public String getActiveStrategy() { return activeStrategy != null ? activeStrategy : "RATIOS"; }
    public void setActiveStrategy(String activeStrategy) { this.activeStrategy = activeStrategy; }

    private final java.util.Map<String, Long> strategyLoadedAt = new java.util.concurrent.ConcurrentHashMap<>();

    public void selectStrategy(String strat) {
        this.activeStrategy = (strat != null && !strat.trim().isEmpty()) ? strat.trim().toUpperCase() : "RATIOS";
        if ("SILVER_BULLET".equals(this.activeStrategy)) {
            this.activeStrategy = "SILVERBULLET";
        }
        String cacheKey = this.activeStrategy + ":" + String.valueOf(this.selectedAccountId);
        Long lastTs = strategyLoadedAt.get(cacheKey);
        if (lastTs != null && (System.currentTimeMillis() - lastTs) < 60_000L) {
            return;
        }
        strategyLoadedAt.put(cacheKey, System.currentTimeMillis());
        if ("CART".equals(this.activeStrategy)) {
            java.util.concurrent.CompletableFuture<Void> f1 = java.util.concurrent.CompletableFuture.runAsync(this::loadUserCartList, UI_IO_EXECUTOR);
            java.util.concurrent.CompletableFuture<Void> f2 = java.util.concurrent.CompletableFuture.runAsync(this::loadCartActiveCycles, UI_IO_EXECUTOR);
            java.util.concurrent.CompletableFuture.allOf(f1, f2).join();
            if (this.selectedUserCart != null) {
                onSelectUserCart(this.selectedUserCart);
            } else if (this.userCartList != null && !this.userCartList.isEmpty()) {
                onSelectUserCart(this.userCartList.get(0));
            } else {
                initCartState();
            }
        } else if ("SNIPER".equals(this.activeStrategy)) {
            java.util.concurrent.CompletableFuture<Void> f1 = java.util.concurrent.CompletableFuture.runAsync(this::loadUserSniperList, UI_IO_EXECUTOR);
            java.util.concurrent.CompletableFuture<Void> f2 = java.util.concurrent.CompletableFuture.runAsync(this::loadSniperActiveCycles, UI_IO_EXECUTOR);
            java.util.concurrent.CompletableFuture.allOf(f1, f2).join();
            if (this.selectedUserSniper != null) {
                onSelectUserSniper(this.selectedUserSniper);
            } else if (this.userSniperList != null && !this.userSniperList.isEmpty()) {
                onSelectUserSniper(this.userSniperList.get(0));
            } else {
                initSniperState();
            }
        } else if ("BREAKOUT".equals(this.activeStrategy)) {
            java.util.concurrent.CompletableFuture<Void> f1 = java.util.concurrent.CompletableFuture.runAsync(this::loadUserBreakoutList, UI_IO_EXECUTOR);
            java.util.concurrent.CompletableFuture<Void> f2 = java.util.concurrent.CompletableFuture.runAsync(this::loadBreakoutActiveCycles, UI_IO_EXECUTOR);
            java.util.concurrent.CompletableFuture.allOf(f1, f2).join();
            if (this.selectedUserBreakout != null) {
                onSelectUserBreakout(this.selectedUserBreakout);
            } else if (this.userBreakoutList != null && !this.userBreakoutList.isEmpty()) {
                onSelectUserBreakout(this.userBreakoutList.get(0));
            } else {
                initBreakoutState();
            }
        } else if ("SILVERBULLET".equals(this.activeStrategy) || "SILVER_BULLET".equals(this.activeStrategy)) {
            this.activeStrategy = "SILVERBULLET";
            java.util.concurrent.CompletableFuture<Void> f1 = java.util.concurrent.CompletableFuture.runAsync(this::loadUserSilverBulletList, UI_IO_EXECUTOR);
            java.util.concurrent.CompletableFuture<Void> f2 = java.util.concurrent.CompletableFuture.runAsync(this::loadSilverBulletActiveCycles, UI_IO_EXECUTOR);
            java.util.concurrent.CompletableFuture.allOf(f1, f2).join();
            if (this.selectedUserSilverBullet != null) {
                onSelectUserSilverBullet(this.selectedUserSilverBullet);
            } else if (this.userSilverBulletList != null && !this.userSilverBulletList.isEmpty()) {
                onSelectUserSilverBullet(this.userSilverBulletList.get(0));
            } else {
                initSilverBulletState();
            }
        } else if ("QTREND".equals(this.activeStrategy)) {
            java.util.concurrent.CompletableFuture<Void> f1 = java.util.concurrent.CompletableFuture.runAsync(this::loadUserQTrendList, UI_IO_EXECUTOR);
            java.util.concurrent.CompletableFuture<Void> f2 = java.util.concurrent.CompletableFuture.runAsync(this::loadQTrendActiveCycles, UI_IO_EXECUTOR);
            java.util.concurrent.CompletableFuture.allOf(f1, f2).join();
            if (this.selectedUserQTrend != null) {
                onSelectUserQTrend(this.selectedUserQTrend);
            } else if (this.userQTrendList != null && !this.userQTrendList.isEmpty()) {
                onSelectUserQTrend(this.userQTrendList.get(0));
            } else {
                initQTrendState();
            }
        } else if ("ICHIMOKU".equals(this.activeStrategy)) {
            java.util.concurrent.CompletableFuture<Void> f1 = java.util.concurrent.CompletableFuture.runAsync(this::loadUserIchimokuList, UI_IO_EXECUTOR);
            java.util.concurrent.CompletableFuture<Void> f2 = java.util.concurrent.CompletableFuture.runAsync(this::loadIchimokuActiveCycles, UI_IO_EXECUTOR);
            java.util.concurrent.CompletableFuture.allOf(f1, f2).join();
            if (this.selectedUserIchimoku != null) {
                onSelectUserIchimoku(this.selectedUserIchimoku);
            } else if (this.userIchimokuList != null && !this.userIchimokuList.isEmpty()) {
                onSelectUserIchimoku(this.userIchimokuList.get(0));
            } else {
                initIchimokuState();
            }
        } else if ("VWAP".equals(this.activeStrategy)) {
            initVwapState();
        } else if ("PATRON4H".equals(this.activeStrategy)) {
            initPatron4hState();
        } else if ("SPEEDBOT".equals(this.activeStrategy)) {
            initSpeedBotState();
        }
    }

    public int getActiveCartTabIndex() { return activeCartTabIndex; }
    public void setActiveCartTabIndex(int activeCartTabIndex) { this.activeCartTabIndex = activeCartTabIndex; }

    public String getActiveCartAccordionIndex() { return activeCartAccordionIndex; }
    public void setActiveCartAccordionIndex(String activeCartAccordionIndex) { this.activeCartAccordionIndex = activeCartAccordionIndex; }

    public void onCartTabChange(org.primefaces.event.TabChangeEvent event) {
        if (event != null && event.getComponent() instanceof org.primefaces.component.tabview.TabView) {
            org.primefaces.component.tabview.TabView tv = (org.primefaces.component.tabview.TabView) event.getComponent();
            this.activeCartTabIndex = tv.getActiveIndex();
            if (this.activeCartTabIndex == 3) {
                loadCartRealTradesMovimientos();
            }
        }
    }

    public void onCartAccordionTabChange(org.primefaces.event.TabChangeEvent event) {
        if (event != null && event.getComponent() instanceof org.primefaces.component.accordionpanel.AccordionPanel) {
            org.primefaces.component.accordionpanel.AccordionPanel ap = (org.primefaces.component.accordionpanel.AccordionPanel) event.getComponent();
            this.activeCartAccordionIndex = ap.getActiveIndex();
        }
    }

    public List<UserRatioDto> getUserCartList() {
        sortSec1ByPlaDescThenAlpha(userCartList);
        return userCartList;
    }
    public void setUserCartList(List<UserRatioDto> userCartList) { this.userCartList = userCartList; }
    public UserRatioDto getSelectedUserCart() { return selectedUserCart; }
    public void setSelectedUserCart(UserRatioDto selectedUserCart) { this.selectedUserCart = selectedUserCart; }
    public Integer getCurrentCartId() { return currentCartId; }
    public void setCurrentCartId(Integer currentCartId) { this.currentCartId = currentCartId; }
    public boolean isCartExistsInDb() { return cartExistsInDb; }
    public boolean isCartHasActiveTradesInDb() { return cartHasActiveTradesInDb; }
    public boolean isCartEditBlocked() { return isReadOnly() || this.cartHasActiveTradesInDb; }

    public String getCartCalibrationTabTitle() {
        return (currentCartId != null && currentCartId > 0)
                ? ("2. Calibración " + currentCartId + " (" + selectedCartPair + ")")
                : ("2. Calibración (" + selectedCartPair + ")");
    }

    public String getSelectedCartPair() { return selectedCartPair; }
    public void setSelectedCartPair(String selectedCartPair) { this.selectedCartPair = selectedCartPair; }
    public String getCartTimeframe() { return cartTimeframe; }
    public void setCartTimeframe(String cartTimeframe) { this.cartTimeframe = cartTimeframe; }
    public Integer getCartDaysBack() { return cartDaysBack; }
    public void setCartDaysBack(Integer cartDaysBack) { this.cartDaysBack = cartDaysBack; }
    public Integer getCartSmaPeriod() { return cartSmaPeriod; }
    public void setCartSmaPeriod(Integer cartSmaPeriod) { this.cartSmaPeriod = cartSmaPeriod; }
    public Integer getCartCarWindow() { return cartCarWindow; }
    public void setCartCarWindow(Integer cartCarWindow) { this.cartCarWindow = cartCarWindow; }
    public Integer getCartEmaSugerida() { return cartEmaSugerida != null ? cartEmaSugerida : 20; }
    public void setCartEmaSugerida(Integer cartEmaSugerida) { this.cartEmaSugerida = cartEmaSugerida; }
    public Double getCartCarMultiplier() { return cartCarMultiplier; }
    public void setCartCarMultiplier(Double cartCarMultiplier) { this.cartCarMultiplier = cartCarMultiplier; }
    public boolean isCartOperar() { return cartOperar; }
    public void setCartOperar(boolean cartOperar) { this.cartOperar = cartOperar; }
    public String getCartAccionCierre() { return cartAccionCierre; }
    public void setCartAccionCierre(String cartAccionCierre) { this.cartAccionCierre = cartAccionCierre; }

    public boolean isCartFiltroHorario() { return cartFiltroHorario; }
    public void setCartFiltroHorario(boolean cartFiltroHorario) { this.cartFiltroHorario = cartFiltroHorario; }
    public String getCartHoraInicio() { return cartHoraInicio != null && !cartHoraInicio.trim().isEmpty() ? cartHoraInicio : "08:00"; }
    public void setCartHoraInicio(String cartHoraInicio) { this.cartHoraInicio = cartHoraInicio; }
    public String getCartHoraFin() { return cartHoraFin != null && !cartHoraFin.trim().isEmpty() ? cartHoraFin : "16:00"; }
    public void setCartHoraFin(String cartHoraFin) { this.cartHoraFin = cartHoraFin; }
    public boolean isCartUsarTSL() { return cartUsarTSL; }
    public boolean getCartUsarTSL() { return cartUsarTSL; }
    public void setCartUsarTSL(boolean cartUsarTSL) { this.cartUsarTSL = cartUsarTSL; }
    public boolean isCartUsarTsl() { return cartUsarTSL; }
    public boolean getCartUsarTsl() { return cartUsarTSL; }
    public void setCartUsarTsl(boolean cartUsarTsl) { this.cartUsarTSL = cartUsarTsl; }
    public boolean isCartSalirBreakeven() { return cartSalirBreakeven; }
    public boolean getCartSalirBreakeven() { return cartSalirBreakeven; }
    public void setCartSalirBreakeven(boolean cartSalirBreakeven) { this.cartSalirBreakeven = cartSalirBreakeven; }
    public boolean isCartEsperarCierreVela() { return cartEsperarCierreVela; }
    public boolean getCartEsperarCierreVela() { return cartEsperarCierreVela; }
    public void setCartEsperarCierreVela(boolean cartEsperarCierreVela) { this.cartEsperarCierreVela = cartEsperarCierreVela; }

    public void onCartEsperarCierreVelaChange() {
        log.info("▶ CART Esperar Cierre Vela cambiado a: {} para {} (Cuenta: {})", this.cartEsperarCierreVela, this.selectedCartPair, this.selectedAccountId);
        actualizarCartBeTsl();
        analyzeCartPair();
    }

    public void onCartBreakEvenChange() {
        log.info("▶ CART BreakEven cambiado a: {} para {} (Cuenta: {})", this.cartSalirBreakeven, this.selectedCartPair, this.selectedAccountId);
        actualizarCartBeTsl();
        analyzeCartPair();
    }

    public void onCartTslChange() {
        log.info("▶ CART TSL cambiado a: {} para {} (Cuenta: {})", this.cartUsarTSL, this.selectedCartPair, this.selectedAccountId);
        actualizarCartBeTsl();
        analyzeCartPair();
    }

    public void actualizarCartBeTsl() {
        try {
            if (this.selectedCartPair == null || this.selectedCartPair.trim().isEmpty()) return;

            Integer userId = (securityBean != null && securityBean.getSelectedUserId() != null)
                    ? securityBean.getSelectedUserId()
                    : (securityBean != null ? securityBean.getIdUsuario() : 1);
            if (userId == null) userId = 1;

            if (this.selectedAccountId == null && this.userAccountsCombo != null && !this.userAccountsCombo.isEmpty()) {
                this.selectedAccountId = this.userAccountsCombo.get(0).getIdCuenta();
            }

            RestTemplate restTemplate = SHARED_REST_TEMPLATE;
            org.springframework.http.HttpHeaders headers = new org.springframework.http.HttpHeaders();
            headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);

            java.util.Map<String, Object> payload = new java.util.HashMap<>();
            payload.put("idUsuario", userId);
            payload.put("idCuenta", this.selectedAccountId);
            payload.put("symbol", this.selectedCartPair);
            payload.put("salirBreakeven", this.cartSalirBreakeven);
            payload.put("usarTSL", this.cartUsarTSL);
            payload.put("esperarCierreVela", this.cartEsperarCierreVela);

            org.springframework.http.HttpEntity<java.util.Map<String, Object>> requestEntity = new org.springframework.http.HttpEntity<>(payload, headers);
            String url = backendUrl + "/api/v1/user-cart/update-be-tsl";
            org.springframework.http.ResponseEntity<String> response = restTemplate.postForEntity(url, requestEntity, String.class);
            if (response.getStatusCode().is2xxSuccessful()) {
                loadUserCartList();
                javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                        new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_INFO,
                                "RIDER / CART", "BE y TSL actualizados para " + this.selectedCartPair + " (BE: " + (this.cartSalirBreakeven ? "ON" : "OFF") + ", TSL: " + (this.cartUsarTSL ? "ON" : "OFF") + ")"));
            }
        } catch (Exception e) {
            log.error("Error al actualizar CART BE/TSL: {}", e.getMessage());
        }
    }
    public String getCartOptimalHoraInicio() { return cartOptimalHoraInicio != null ? cartOptimalHoraInicio : "08:00"; }
    public void setCartOptimalHoraInicio(String cartOptimalHoraInicio) { this.cartOptimalHoraInicio = cartOptimalHoraInicio; }
    public String getCartOptimalHoraFin() { return cartOptimalHoraFin != null ? cartOptimalHoraFin : "16:00"; }
    public void setCartOptimalHoraFin(String cartOptimalHoraFin) { this.cartOptimalHoraFin = cartOptimalHoraFin; }
    public String getCartOptimalHoursLabel() { return cartOptimalHoursLabel != null ? cartOptimalHoursLabel : "08:00 - 16:00 CST"; }
    public void setCartOptimalHoursLabel(String cartOptimalHoursLabel) { this.cartOptimalHoursLabel = cartOptimalHoursLabel; }
    public Double getCartOptimalWinRate() { return cartOptimalWinRate; }
    public void setCartOptimalWinRate(Double cartOptimalWinRate) { this.cartOptimalWinRate = cartOptimalWinRate; }
    public Double getCartOptimalReturnPct() { return cartOptimalReturnPct; }
    public void setCartOptimalReturnPct(Double cartOptimalReturnPct) { this.cartOptimalReturnPct = cartOptimalReturnPct; }

    public void applyOptimalCartHours() {
        if (this.cartOptimalHoraInicio != null && !this.cartOptimalHoraInicio.trim().isEmpty()) {
            this.cartHoraInicio = this.cartOptimalHoraInicio;
        }
        if (this.cartOptimalHoraFin != null && !this.cartOptimalHoraFin.trim().isEmpty()) {
            this.cartHoraFin = this.cartOptimalHoraFin;
        }
        this.cartFiltroHorario = true;
        analyzeCartPair();
        javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_INFO,
                        "Horario Recomendado Aplicado",
                        "Se estableció el horario operativo " + this.cartHoraInicio + " a " + this.cartHoraFin + " CST."));
    }

    public List<String> getAvailableHours() {
        if (this.availableHours == null) {
            List<String> hrs = new ArrayList<>();
            for (int h = 0; h < 24; h++) {
                hrs.add(String.format(java.util.Locale.US, "%02d:00", h));
                hrs.add(String.format(java.util.Locale.US, "%02d:30", h));
            }
            this.availableHours = hrs;
        }
        return this.availableHours;
    }
    public java.util.Date getCartStartDate() { return cartStartDate; }
    public void setCartStartDate(java.util.Date cartStartDate) { this.cartStartDate = cartStartDate; }
    public java.util.Date getCartEndDate() { return cartEndDate; }
    public void setCartEndDate(java.util.Date cartEndDate) { this.cartEndDate = cartEndDate; }

    public String getCartHistoryJson() { return cartHistoryJson; }
    public void setCartHistoryJson(String cartHistoryJson) { this.cartHistoryJson = cartHistoryJson; }
    public String getCartBtHistoryJson() { return cartBtHistoryJson; }
    public void setCartBtHistoryJson(String cartBtHistoryJson) { this.cartBtHistoryJson = cartBtHistoryJson; }
    public String getCartBtTradesJson() { return cartBtTradesJson; }
    public void setCartBtTradesJson(String cartBtTradesJson) { this.cartBtTradesJson = cartBtTradesJson; }
    public String getCartBtEquityCurveJson() { return cartBtEquityCurveJson; }
    public void setCartBtEquityCurveJson(String cartBtEquityCurveJson) { this.cartBtEquityCurveJson = cartBtEquityCurveJson; }
    public List<SignalTradeDto> getCartBtTradesList() { return cartBtTradesList; }
    public SignalBacktestMetricsDto getCartBtMetrics() { return cartBtMetrics; }
    public String getCartBtStartDate() { return cartBtStartDate; }
    public String getCartBtEndDate() { return cartBtEndDate; }
    public Integer getCartBtTotalBars() { return cartBtTotalBars; }
    public Integer getCartBtTotalDays() { return cartBtTotalDays; }
    public Integer getCartBtTotalCycles() { return cartBtTotalCycles; }
    public String getFormattedCartBtTotalBars() { return String.format(java.util.Locale.US, "%,d", cartBtTotalBars != null ? cartBtTotalBars : 0); }
    public String getFormattedCartBtTotalDays() { return String.format(java.util.Locale.US, "%,d", cartBtTotalDays != null ? cartBtTotalDays : 0); }
    public String getFormattedCartBtTotalCycles() { return String.format(java.util.Locale.US, "%,d", cartBtTotalCycles != null ? cartBtTotalCycles : 0); }
    public String getFormattedCartBtInitialCapital() { return String.format(java.util.Locale.US, "%,.2f", cartBtInitialCapital != null ? cartBtInitialCapital : 1000.0); }
    public String getFormattedCartBtAllocationPct() { return String.format(java.util.Locale.US, "%.1f", cartBtAllocationPct != null ? cartBtAllocationPct : 1.0); }
    public String getFormattedCartBtFinalCapital() { return String.format(java.util.Locale.US, "%,.2f", cartBtMetrics != null ? cartBtMetrics.getFinalCapital() : 1000.0); }
    public String getFormattedCartBtTotalPnl() { return String.format(java.util.Locale.US, "%,.2f", cartBtMetrics != null ? cartBtMetrics.getNetProfit() : 0.0); }
    public String getCartBtFormattedAvgCycleTime() {
        double hrs = cartBtAvgCycleHours != null ? cartBtAvgCycleHours : 0.0;
        if (hrs <= 0.0) return "—";
        if (hrs >= 24.0) return String.format(java.util.Locale.US, "%.1f días", hrs / 24.0);
        return String.format(java.util.Locale.US, "%.1f hrs", hrs);
    }

    public List<RealTradeItemDto> getCartRealTradesList() { return cartRealTradesList; }
    public RealTradesSummaryDto getCartRealTradesSummary() { return cartRealTradesSummary; }
    public String getCartRealTradesEquityCurveJson() { return cartRealTradesEquityCurveJson; }
    public String getCartRealTradesJson() { return cartRealTradesJson != null ? cartRealTradesJson : "[]"; }
    public void setCartRealTradesJson(String cartRealTradesJson) { this.cartRealTradesJson = cartRealTradesJson; }
    public java.util.Date getCartRealTradesStartDate() { return cartRealTradesStartDate; }
    public void setCartRealTradesStartDate(java.util.Date cartRealTradesStartDate) { this.cartRealTradesStartDate = cartRealTradesStartDate; }
    public java.util.Date getCartRealTradesEndDate() { return cartRealTradesEndDate; }
    public void setCartRealTradesEndDate(java.util.Date cartRealTradesEndDate) { this.cartRealTradesEndDate = cartRealTradesEndDate; }

    public List<ActiveCycleSummaryDto> getCartActiveCycles() { return cartActiveCycles; }
    public ActiveCycleSummaryDto getCartActiveCycleSummary() { return cartActiveCycleSummary; }

    public String getCartActiveTradesJson() {
        if (cartActiveCycleSummary != null && cartActiveCycleSummary.getTradesJson() != null && !cartActiveCycleSummary.getTradesJson().equals("[]")) {
            return cartActiveCycleSummary.getTradesJson();
        }
        return "[]";
    }
    public void setCartActiveTradesJson(String cartActiveTradesJson) {
        // No-op para compatibilidad con JSF Update Model phase
    }

    public String getCartActiveCycleSummaryJson() {
        if (cartActiveCycleSummary == null || !cartActiveCycleSummary.isHasActiveCycle() || cartActiveCycleSummary.getTotalOpenTrades() <= 0) {
            return "{\"hasActiveCycle\":false,\"totalOpenTrades\":0,\"totalPnl\":0.0,\"formattedTotalPnl\":\"0.00\",\"returnPct\":0.0,\"formattedReturnPct\":\"0.0%\",\"dirA\":\"\",\"isBuyA\":true}";
        }
        try {
            com.fasterxml.jackson.databind.ObjectMapper mapper = new com.fasterxml.jackson.databind.ObjectMapper();
            java.util.Map<String, Object> map = new java.util.HashMap<>();
            map.put("hasActiveCycle", true);
            map.put("totalOpenTrades", cartActiveCycleSummary.getTotalOpenTrades());
            map.put("totalPnl", cartActiveCycleSummary.getTotalPnl());
            map.put("formattedTotalPnl", cartActiveCycleSummary.getFormattedTotalPnl());
            map.put("returnPct", cartActiveCycleSummary.getReturnPct());
            map.put("formattedReturnPct", cartActiveCycleSummary.getFormattedReturnPct());
            map.put("dirA", cartActiveCycleSummary.getDirA() != null ? cartActiveCycleSummary.getDirA() : "");
            map.put("isBuyA", cartActiveCycleSummary.isBuyA());
            return mapper.writeValueAsString(map);
        } catch (Exception e) {
            return "{\"hasActiveCycle\":false,\"totalOpenTrades\":0,\"totalPnl\":0.0,\"formattedTotalPnl\":\"0.00\",\"returnPct\":0.0,\"formattedReturnPct\":\"0.0%\",\"dirA\":\"\",\"isBuyA\":true}";
        }
    }
    public void setCartActiveCycleSummaryJson(String cartActiveCycleSummaryJson) {
        // No-op para compatibilidad con JSF Update Model phase
    }

    public void closeCartPosition(String symbol) {
        if (isReadOnly()) {
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_WARN,
                            "Modo Solo Lectura", "No puedes cerrar operaciones de otro usuario."));
            return;
        }
        try {
            Integer accId = this.selectedAccountId != null ? this.selectedAccountId : 2;
            RestTemplate restTemplate = OPTIMIZER_REST_TEMPLATE;
            org.springframework.http.HttpHeaders headers = new org.springframework.http.HttpHeaders();
            headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);
            java.util.Map<String, Object> payload = new java.util.HashMap<>();
            payload.put("symbol", symbol);
            payload.put("operar", 0);
            org.springframework.http.HttpEntity<java.util.Map<String, Object>> entity = new org.springframework.http.HttpEntity<>(payload, headers);
            String url = backendUrl + "/api/v1/trades/close-cart/" + accId;
            restTemplate.postForEntity(url, entity, String.class);
            loadCartActiveCycles();
            analyzeCartPair();
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_INFO,
                            "Cierre RIDER", "Posición cerrada exitosamente para " + symbol));
        } catch (Exception e) {
            log.error("Error cerrando posición RIDER para {}: {}", symbol, e.getMessage());
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_ERROR,
                            "Error Cierre", "No se pudo cerrar la posición RIDER: " + e.getMessage()));
        }
    }

    public void initCartState() {
        try {
            String prevAccordion = this.activeCartAccordionIndex;
            Integer prevCartId = (this.selectedUserCart != null && this.selectedUserCart.getId() != null)
                    ? this.selectedUserCart.getId()
                    : this.currentCartId;
            String prevSymbol = this.selectedCartPair;

            loadUserCartList();
            loadCartActiveCycles();

            if (this.userCartList != null && !this.userCartList.isEmpty()) {
                UserRatioDto targetCart = null;
                if (prevCartId != null) {
                    for (UserRatioDto u : this.userCartList) {
                        if (prevCartId.equals(u.getId())) {
                            targetCart = u;
                            break;
                        }
                    }
                }
                if (targetCart == null && prevSymbol != null && !prevSymbol.trim().isEmpty()) {
                    for (UserRatioDto u : this.userCartList) {
                        if (prevSymbol.equalsIgnoreCase(u.getNumerador())) {
                            targetCart = u;
                            break;
                        }
                    }
                }
                if (targetCart == null) {
                    targetCart = this.userCartList.get(0);
                }
                onSelectUserCart(targetCart);
                if (prevAccordion != null && !prevAccordion.trim().isEmpty()) {
                    this.activeCartAccordionIndex = prevAccordion;
                }
            } else {
                if (this.selectedCartPair == null || this.selectedCartPair.trim().isEmpty()) {
                    this.selectedCartPair = (this.selectedPair != null && !this.selectedPair.isEmpty()) ? this.selectedPair : "EUR/USD";
                }
                this.cartExistsInDb = false;
                this.currentCartId = null;
                this.cartOperar = false;
                analyzeCartPair();
                loadCartRealTradesMovimientos();
            }
        } catch (Exception e) {
            log.warn("Error inicializando estado de CART: {}", e.getMessage());
        }
    }

    public void loadUserCartList() {
        try {
            Integer userId = (securityBean != null && securityBean.getSelectedUserId() != null)
                    ? securityBean.getSelectedUserId()
                    : (securityBean != null ? securityBean.getIdUsuario() : 1);
            if (userId == null) userId = 1;

            RestTemplate restTemplate = SHARED_REST_TEMPLATE;
            ObjectMapper mapper = SHARED_MAPPER;
            String url = backendUrl + "/api/v1/user-cart/" + userId + (selectedAccountId != null ? "?idCuenta=" + selectedAccountId : "");
            String responseStr = restTemplate.getForObject(url, String.class);
            List<UserRatioDto> list = new ArrayList<>();
            if (responseStr != null && !responseStr.isEmpty()) {
                JsonNode rootNode = mapper.readTree(responseStr);
                if (rootNode.isArray()) {
                    for (JsonNode item : rootNode) {
                        UserRatioDto dto = new UserRatioDto();
                        dto.setId(item.path("id").asInt(0));
                        dto.setIdUsuario(item.path("idUsuario").asInt(userId));
                        dto.setIdCuenta(item.path("idCuenta").asInt(selectedAccountId != null ? selectedAccountId : 1));
                        String sym = item.path("symbol").asText(item.path("numerador").asText("EUR/USD"));
                        dto.setNumerador(sym);
                        dto.setDenominador("");
                        dto.setTemporalidad(item.path("Temporalidad").asText("1h"));
                        dto.setPeriodo(item.path("periodo").asInt(180));
                        dto.setEmaRapida(item.path("EMARapida").asInt(2));
                        dto.setEmaLenta(item.path("carWindow").asInt(20));
                        dto.setEmaSugerida(item.path("emaSugerida").asInt(dto.getEmaLenta()));
                        if (item.has("carMultiplier") && !item.get("carMultiplier").isNull()) {
                            dto.setCarMultiplier(item.path("carMultiplier").asDouble(1.0));
                        } else {
                            dto.setCarMultiplier(1.0);
                        }
                        dto.setOperar(item.path("operar").asBoolean(true));
                        dto.setHasOpenTrades(item.path("hasOpenTrades").asBoolean(false));
                        dto.setAccionCierre(item.path("accionCierre").asText("Continua"));
                        dto.setFiltroHorario(item.path("filtroHorario").asBoolean(true));
                        dto.setHoraInicio(item.path("horaInicio").asText("08:00"));
                        dto.setHoraFin(item.path("horaFin").asText("16:00"));
                        dto.setUsarTSL(item.path("usarTSL").asBoolean(true));
                        dto.setEsperarCierreVela(item.path("esperarCierreVela").asBoolean(false));
                        dto.setSalirBreakeven(item.path("salirBreakeven").asBoolean(false));
                        dto.setOrigen(item.path("origen").asText("MANUAL"));
                        dto.setEstadoRecomendacion(item.path("estadoRecomendacion").asText("MANUAL"));
                        dto.setFechaRecomendacion(item.hasNonNull("fechaRecomendacion") ? item.path("fechaRecomendacion").asText(null) : null);
                        dto.setCreatedAt(item.path("createdAt").asText(""));
                        if (item.has("pnlPct") && !item.get("pnlPct").isNull()) dto.setPnlPct(item.get("pnlPct").asDouble());
                        if (item.has("totalWeekMargin") && !item.get("totalWeekMargin").isNull()) dto.setTotalWeekMargin(item.get("totalWeekMargin").asDouble());
                        if (item.has("compatible") && !item.get("compatible").isNull()) dto.setCompatible(item.get("compatible").asBoolean(true));
                        dto.setInsufficientCapital(item.path("insufficientCapital").asBoolean(false));
                        dto.setInsufficientCapitalReason(item.path("insufficientCapitalReason").asText(""));
                        dto.setLossUsdAlert(item.path("lossUsdAlert").asBoolean(false));
                        dto.setLossUsdLimit(item.path("lossUsdLimit").asDouble(0.0));
                        dto.setPorcentajePerdida(item.path("porcentajePerdida").asDouble(1.5));
                        dto.setPriorityRank(item.path("priorityRank").asInt(999999));
                        if (item.has("incompatibleReason") && !item.get("incompatibleReason").isNull()) dto.setIncompatibleReason(item.get("incompatibleReason").asText(""));
                        if (item.has("netProfit") && !item.get("netProfit").isNull()) dto.setNetProfit(item.get("netProfit").asDouble());
                        if (item.has("openPnl") && !item.get("openPnl").isNull()) dto.setOpenPnl(item.get("openPnl").asDouble());
                        if (item.has("closedTrades") && !item.get("closedTrades").isNull()) dto.setClosedTrades(item.get("closedTrades").asInt());
                        if (item.has("openTrades") && !item.get("openTrades").isNull()) dto.setOpenTrades(item.get("openTrades").asInt());
                        if (item.has("winningTrades") && !item.get("winningTrades").isNull()) dto.setWinningTrades(item.get("winningTrades").asInt());
                        if (item.has("winRate") && !item.get("winRate").isNull()) dto.setWinRate(item.get("winRate").asDouble());
                        if (item.has("estimatedCrossPnl") && !item.get("estimatedCrossPnl").isNull()) dto.setEstimatedCrossPnl(item.get("estimatedCrossPnl").asDouble());
                        if (item.has("crossProgressPct") && !item.get("crossProgressPct").isNull()) dto.setCrossProgressPct(item.get("crossProgressPct").asDouble());
                        list.add(dto);
                    }
                }
            }
            sortSec1ByPlaDescThenAlpha(list);
            this.userCartList = list;
        } catch (Exception e) {
            log.error("Error cargando userCART list: {}", e.getMessage());
            this.userCartList = new ArrayList<>();
        }
    }

    public void onCartRowSelect(org.primefaces.event.SelectEvent<UserRatioDto> event) {
        if (event != null && event.getObject() != null) {
            onSelectUserCart(event.getObject());
        }
    }

    public void onSelectUserCart(UserRatioDto cartDto) {
        if (cartDto == null) return;
        if (cartDto.isNuevaRecomendacion()) {
            marcarRecomendacionRevisada("CART", cartDto.getId());
            cartDto.setEstadoRecomendacion("REVISADA");
        }
        this.selectedUserCart = cartDto;
        this.currentCartId = cartDto.getId();
        this.selectedCartPair = cartDto.getNumerador();
        this.cartTimeframe = cartDto.getTemporalidad() != null ? cartDto.getTemporalidad() : "1min";
        this.cartDaysBack = cartDto.getPeriodo() != null ? cartDto.getPeriodo() : 180;
        this.cartSmaPeriod = cartDto.getEmaRapida() != null ? cartDto.getEmaRapida() : 2;
        this.cartCarWindow = cartDto.getEmaLenta() != null ? cartDto.getEmaLenta() : 20;
        this.cartEmaSugerida = cartDto.getEmaSugerida() != null ? cartDto.getEmaSugerida() : 20;
        this.cartCarMultiplier = cartDto.getCarMultiplier() != null ? cartDto.getCarMultiplier() : 1.0;
        this.cartOperar = Boolean.TRUE.equals(cartDto.getOperar());
        this.cartAccionCierre = cartDto.getAccionCierre() != null ? cartDto.getAccionCierre() : "Continua";
        this.cartFiltroHorario = cartDto.getFiltroHorario() != null ? cartDto.getFiltroHorario() : true;
        this.cartHoraInicio = cartDto.getHoraInicio() != null ? cartDto.getHoraInicio() : "08:00";
        this.cartHoraFin = cartDto.getHoraFin() != null ? cartDto.getHoraFin() : "16:00";
        this.cartUsarTSL = cartDto.getUsarTSL() != null ? cartDto.getUsarTSL() : true;
        this.cartEsperarCierreVela = cartDto.getEsperarCierreVela() != null ? cartDto.getEsperarCierreVela() : false;
        this.cartSalirBreakeven = cartDto.getSalirBreakeven() != null ? cartDto.getSalirBreakeven() : false;
        this.cartExistsInDb = true;
        this.cartHasActiveTradesInDb = Boolean.TRUE.equals(cartDto.getHasOpenTrades());
        this.activeCartAccordionIndex = "1";
        loadCartActiveCycles();
        analyzeCartPair();
        loadCartRealTradesMovimientos();
    }

    public void onSelectUserCartBySymbol(String symbol) {
        if (symbol == null || symbol.trim().isEmpty()) return;
        if (this.userCartList != null) {
            for (UserRatioDto u : this.userCartList) {
                if (symbol.equalsIgnoreCase(u.getNumerador()) || symbol.equalsIgnoreCase(u.getDenominador())) {
                    onSelectUserCart(u);
                    return;
                }
            }
        }
        this.selectedCartPair = symbol;
        this.cartExistsInDb = false;
        analyzeCartPair();
        loadCartRealTradesMovimientos();
    }

    public void onCartSymbolChange() {
        try {
            Integer userId = (securityBean != null && securityBean.getSelectedUserId() != null)
                    ? securityBean.getSelectedUserId()
                    : (securityBean != null ? securityBean.getIdUsuario() : 1);
            String encSym = java.net.URLEncoder.encode(this.selectedCartPair != null ? this.selectedCartPair : "EUR/USD", "UTF-8");
            String url = backendUrl + "/api/v1/user-cart/buscar?symbol=" + encSym
                    + (selectedAccountId != null ? "&idCuenta=" + selectedAccountId : "&idUsuario=" + userId);
            RestTemplate restTemplate = SHARED_REST_TEMPLATE;
            String resp = restTemplate.getForObject(url, String.class);
            if (resp != null && !resp.isEmpty()) {
                ObjectMapper mapper = SHARED_MAPPER;
                JsonNode node = mapper.readTree(resp);
                if (node.path("found").asBoolean(false)) {
                    this.cartExistsInDb = true;
                    this.currentCartId = node.path("id").asInt(0);
                    this.cartTimeframe = node.path("Temporalidad").asText("1min");
                    this.cartDaysBack = node.path("periodo").asInt(180);
                    this.cartSmaPeriod = node.path("EMARapida").asInt(2);
                    this.cartCarWindow = node.path("carWindow").asInt(20);
                    this.cartEmaSugerida = node.path("emaSugerida").asInt(this.cartCarWindow != null ? this.cartCarWindow : 20);
                    this.cartCarMultiplier = node.path("carMultiplier").asDouble(1.0);
                    this.cartOperar = node.path("operar").asBoolean(true);
                    this.cartAccionCierre = node.path("accionCierre").asText("Continua");
                    this.cartFiltroHorario = node.path("filtroHorario").asBoolean(true);
                    this.cartHoraInicio = node.path("horaInicio").asText("08:00");
                    this.cartHoraFin = node.path("horaFin").asText("16:00");
                    this.cartUsarTSL = node.path("usarTSL").asBoolean(true);
                    this.cartEsperarCierreVela = node.path("esperarCierreVela").asBoolean(false);
                    this.cartHasActiveTradesInDb = node.path("hasOpenTrades").asBoolean(false);
                } else {
                    this.cartExistsInDb = false;
                    this.currentCartId = null;
                    this.cartEmaSugerida = 20;
                    this.cartOperar = false;
                    this.cartFiltroHorario = true;
                    this.cartHoraInicio = "08:00";
                    this.cartHoraFin = "16:00";
                    this.cartUsarTSL = true;
                    this.cartEsperarCierreVela = false;
                    this.cartHasActiveTradesInDb = false;
                }
            }
        } catch (Exception e) {
            log.warn("Error buscando par CART: {}", e.getMessage());
        }
        analyzeCartPair();
        loadCartRealTradesMovimientos();
    }

    public void pollCartLive() {
        if (!"CART".equalsIgnoreCase(this.activeStrategy)) return;
        try {
            if (this.selectedCartPair == null || this.selectedCartPair.trim().isEmpty()) {
                this.selectedCartPair = "EUR/USD";
            }
            String encSym = java.net.URLEncoder.encode(this.selectedCartPair, "UTF-8");
            String url = String.format(java.util.Locale.US,
                    "%s/api/v1/cart/analysis/%s?timeframe=%s&days=%d&smaPeriod=%d&carWindow=%d&carMultiplier=%.2f&usarTSL=%b&salirBreakeven=%b&esperarCierreVela=%b&live_only=true%s",
                    backendUrl,
                    encSym,
                    this.cartTimeframe != null ? this.cartTimeframe : "1min",
                    this.cartDaysBack != null ? this.cartDaysBack : 180,
                    this.cartSmaPeriod != null ? this.cartSmaPeriod : 2,
                    this.cartCarWindow != null ? this.cartCarWindow : 20,
                    this.cartCarMultiplier != null ? this.cartCarMultiplier : 1.0,
                    this.cartUsarTSL,
                    this.cartSalirBreakeven,
                    this.cartEsperarCierreVela,
                    this.selectedAccountId != null ? ("&idCuenta=" + this.selectedAccountId) : ""
            );
            java.util.concurrent.CompletableFuture<String> histFuture = java.util.concurrent.CompletableFuture.supplyAsync(
                    () -> SHARED_REST_TEMPLATE.getForObject(url, String.class), UI_IO_EXECUTOR);
            java.util.concurrent.CompletableFuture<Void> cyclesFuture = java.util.concurrent.CompletableFuture.runAsync(
                    this::loadCartActiveCycles, UI_IO_EXECUTOR);
            String resp = histFuture.join();
            cyclesFuture.join();
            if (resp != null && !resp.isEmpty()) {
                JsonNode root = SHARED_MAPPER.readTree(resp);
                JsonNode calibHist = root.path("calibHistory");
                if (calibHist.isArray()) {
                    this.cartHistoryJson = SHARED_MAPPER.writeValueAsString(calibHist);
                }
            }
        } catch (Exception e) {
            log.error("Error en pollCartLive: {}", e.getMessage());
        }
    }

    public void analyzeCartPair() {
        try {
            if (this.selectedCartPair == null || this.selectedCartPair.trim().isEmpty()) {
                this.selectedCartPair = "EUR/USD";
            }
            String encSym = java.net.URLEncoder.encode(this.selectedCartPair, "UTF-8");
            String encHi = java.net.URLEncoder.encode(this.cartHoraInicio != null ? this.cartHoraInicio.trim() : "08:00", "UTF-8");
            String encHf = java.net.URLEncoder.encode(this.cartHoraFin != null ? this.cartHoraFin.trim() : "16:00", "UTF-8");
            String url = String.format(java.util.Locale.US,
                    "%s/api/v1/cart/analysis/%s?timeframe=%s&days=%d&smaPeriod=%d&carWindow=%d&carMultiplier=%.2f&usarTSL=%b&salirBreakeven=%b&filtroHorario=%b&horaInicio=%s&horaFin=%s&esperarCierreVela=%b%s",
                    backendUrl,
                    encSym,
                    this.cartTimeframe != null ? this.cartTimeframe : "1min",
                    this.cartDaysBack != null ? this.cartDaysBack : 180,
                    this.cartSmaPeriod != null ? this.cartSmaPeriod : 2,
                    this.cartCarWindow != null ? this.cartCarWindow : 20,
                    this.cartCarMultiplier != null ? this.cartCarMultiplier : 1.0,
                    this.cartUsarTSL,
                    this.cartSalirBreakeven,
                    this.cartFiltroHorario,
                    encHi,
                    encHf,
                    this.cartEsperarCierreVela,
                    this.selectedAccountId != null ? ("&idCuenta=" + this.selectedAccountId) : ""
            );
            RestTemplate restTemplate = SHARED_REST_TEMPLATE;
            String resp = restTemplate.getForObject(url, String.class);
            if (resp != null && !resp.isEmpty()) {
                ObjectMapper mapper = SHARED_MAPPER;
                JsonNode root = mapper.readTree(resp);
                this.cartBtInitialCapital = root.path("initialCapital").asDouble(1000.0);
                this.cartBtAllocationPct = root.path("allocationPct").asDouble(1.0);

                JsonNode calibHist = root.path("calibHistory");
                this.cartHistoryJson = calibHist.isArray() ? mapper.writeValueAsString(calibHist) : "[]";

                JsonNode bt = root.path("backtest");
                if (!bt.isMissingNode()) {
                    this.cartBtStartDate = bt.path("startDate").asText("-");
                    this.cartBtEndDate = bt.path("endDate").asText("-");
                    this.cartBtTotalBars = bt.path("totalBars").asInt(0);
                    this.cartBtTotalDays = bt.path("totalDays").asInt(0);
                    this.cartBtTotalCycles = bt.path("totalCycles").asInt(0);
                    this.cartBtAvgCycleHours = bt.path("avgCycleHours").asDouble(0.0);

                    JsonNode btHist = bt.path("history");
                    this.cartBtHistoryJson = btHist.isArray() ? mapper.writeValueAsString(btHist) : "[]";

                    JsonNode btEq = bt.path("equityCurve");
                    this.cartBtEquityCurveJson = btEq.isArray() ? mapper.writeValueAsString(btEq) : "[]";

                    JsonNode btTrades = bt.path("trades");
                    this.cartBtTradesJson = btTrades.isArray() ? mapper.writeValueAsString(btTrades) : "[]";

                    List<SignalTradeDto> tList = new ArrayList<>();
                    int btEntryCounter = 1;
                    if (btTrades.isArray()) {
                        for (JsonNode tn : btTrades) {
                            if (tn.path("isSubtotal").asBoolean(false)) {
                                continue;
                            }
                            SignalTradeDto st = new SignalTradeDto();
                            st.setTradeNum(btEntryCounter++);
                            st.setIsSubtotal(false);
                            st.setIsSkipped(tn.path("isSkipped").asBoolean(false));
                            st.setIsOpen(tn.path("isOpen").asBoolean(false));
                            st.setDirection(tn.path("direction").asText(""));
                            st.setSignalType(tn.path("signalType").asText(""));
                            st.setEntryDate(tn.path("entryDate").asText(""));
                            st.setExitDate(tn.path("exitDate").asText(""));
                            st.setDurationBars(tn.path("durationBars").asInt(1));
                            st.setExitReason(tn.path("exitReason").asText(""));
                            st.setEntryPriceA(tn.path("entryPriceA").asDouble(0.0));
                            st.setExitPriceA(tn.path("exitPriceA").asDouble(0.0));
                            st.setAllocatedCapital(tn.path("allocatedCapital").asDouble(0.0));
                            st.setMarginA(tn.path("marginA").asDouble(0.0));
                            st.setUnitsA(tn.path("unitsA").asInt(0));
                            st.setMultA(tn.path("multA").asInt(1));
                            st.setAvailableCapital(tn.path("availableCapital").asDouble(0.0));
                            st.setPeakCapitalRequired(tn.path("peakCapitalRequired").asDouble(0.0));
                            st.setMarginIndicator(tn.path("marginIndicator").asDouble(0.0));
                            st.setReturnPct(tn.path("returnPct").asDouble(0.0));
                            st.setPnl(tn.path("pnl").asDouble(0.0));
                            st.setPnlA(tn.path("pnlA").asDouble(0.0));
                            st.setPipsA(tn.path("pipsA").asDouble(0.0));
                            st.setIsWin(tn.path("isWin").asBoolean(true));
                            st.setAccumCapital(tn.path("accumCapital").asDouble(this.cartBtInitialCapital));
                            tList.add(st);
                        }
                    }
                    this.cartBtTradesList = tList;

                    JsonNode mNode = bt.path("metrics");
                    SignalBacktestMetricsDto mDto = new SignalBacktestMetricsDto();
                    mDto.setTotalTrades(mNode.path("totalTrades").asInt(0));
                    mDto.setWinningTrades(mNode.path("winningTrades").asInt(0));
                    mDto.setLosingTrades(mNode.path("losingTrades").asInt(0));
                    mDto.setWinRate(mNode.path("winRate").asDouble(0.0));
                    mDto.setNetProfit(mNode.path("netProfit").asDouble(0.0));
                    mDto.setTotalReturnPct(mNode.path("totalReturnPct").asDouble(0.0));
                    mDto.setProfitFactor(mNode.path("profitFactor").asDouble(0.0));
                    mDto.setSharpeRatio(mNode.path("sharpeRatio").asDouble(0.0));
                    mDto.setMaxDrawdown(mNode.path("maxDrawdown").asDouble(0.0));
                    mDto.setFinalCapital(mNode.path("finalCapital").asDouble(this.cartBtInitialCapital));
                    mDto.setAvgReturnPerCycle(mNode.path("avgReturnPerCycle").asDouble(0.0));
                    mDto.setAvgPnlPerCycle(mNode.path("avgPnlPerCycle").asDouble(0.0));
                    mDto.setAvgEntriesPerCycle(mNode.path("avgEntriesPerCycle").asDouble(0.0));
                    mDto.setTotalCycles(mNode.path("totalCycles").asInt(0));
                    this.cartBtMetrics = mDto;
                }

                if (root.has("optimalStartHour") && !root.get("optimalStartHour").isNull()) {
                    this.cartOptimalHoraInicio = root.path("optimalStartHour").asText("08:00");
                    this.cartOptimalHoraFin = root.path("optimalEndHour").asText("16:00");
                    this.cartOptimalHoursLabel = root.path("optimalHoursLabel").asText("08:00 - 16:00 CST");
                    if (root.has("optimalWinRate") && !root.get("optimalWinRate").isNull()) {
                        this.cartOptimalWinRate = root.path("optimalWinRate").asDouble();
                    }
                    if (root.has("optimalReturnPct") && !root.get("optimalReturnPct").isNull()) {
                        this.cartOptimalReturnPct = root.path("optimalReturnPct").asDouble();
                    }
                    if (!this.cartExistsInDb) {
                        this.cartHoraInicio = this.cartOptimalHoraInicio;
                        this.cartHoraFin = this.cartOptimalHoraFin;
                        this.cartFiltroHorario = true;
                    }
                }
            }
            loadCartActiveCycles();
        } catch (Exception e) {
            log.error("Error en analyzeCartPair: {}", e.getMessage());
        }
    }

    public void guardarCart() {
        if (isReadOnly()) return;
        try {
            Integer userId = (securityBean != null && securityBean.getSelectedUserId() != null)
                    ? securityBean.getSelectedUserId()
                    : (securityBean != null ? securityBean.getIdUsuario() : 1);
            RestTemplate restTemplate = SHARED_REST_TEMPLATE;
            org.springframework.http.HttpHeaders headers = new org.springframework.http.HttpHeaders();
            headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);

            java.util.Map<String, Object> payload = new java.util.HashMap<>();
            if (this.currentCartId != null) {
                payload.put("id", this.currentCartId);
            } else if (this.selectedUserCart != null && this.selectedUserCart.getId() != null
                    && this.selectedCartPair != null && this.selectedCartPair.equalsIgnoreCase(this.selectedUserCart.getNumerador())) {
                payload.put("id", this.selectedUserCart.getId());
            }
            payload.put("idUsuario", userId != null ? userId : 1);
            payload.put("idCuenta", this.selectedAccountId);
            payload.put("symbol", this.selectedCartPair);
            payload.put("Temporalidad", this.cartTimeframe != null ? this.cartTimeframe : "1min");
            payload.put("periodo", this.cartDaysBack != null ? this.cartDaysBack : 180);
            payload.put("EMARapida", this.cartSmaPeriod != null ? this.cartSmaPeriod : 2);
            payload.put("carWindow", this.cartCarWindow != null ? this.cartCarWindow : 20);
            payload.put("carMultiplier", this.cartCarMultiplier != null ? this.cartCarMultiplier : 1.0);
            payload.put("operar", this.cartOperar);
            payload.put("accionCierre", this.cartAccionCierre != null ? this.cartAccionCierre : "Continua");
            payload.put("filtroHorario", this.cartFiltroHorario);
            payload.put("horaInicio", this.cartHoraInicio != null ? this.cartHoraInicio : "08:00");
            payload.put("horaFin", this.cartHoraFin != null ? this.cartHoraFin : "16:00");
            payload.put("usarTSL", this.cartUsarTSL);
            payload.put("salirBreakeven", this.cartSalirBreakeven);
            payload.put("esperarCierreVela", this.cartEsperarCierreVela);

            org.springframework.http.HttpEntity<java.util.Map<String, Object>> entity = new org.springframework.http.HttpEntity<>(payload, headers);
            restTemplate.postForEntity(backendUrl + "/api/v1/user-cart/guardar", entity, String.class);
            this.cartExistsInDb = true;
            loadUserCartList();
            analyzeCartPair();
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_INFO,
                            "RIDER Guardado", "Se guardó la configuración RIDER para " + this.selectedCartPair));
        } catch (Exception e) {
            log.error("Error guardando CART: {}", e.getMessage());
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_ERROR,
                            "Error al Guardar RIDER", e.getMessage()));
        }
    }

    public void borrarCart() {
        if (isReadOnly()) return;
        try {
            Integer userId = (securityBean != null && securityBean.getSelectedUserId() != null)
                    ? securityBean.getSelectedUserId()
                    : (securityBean != null ? securityBean.getIdUsuario() : 1);
            RestTemplate restTemplate = SHARED_REST_TEMPLATE;
            org.springframework.http.HttpHeaders headers = new org.springframework.http.HttpHeaders();
            headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);

            java.util.Map<String, Object> payload = new java.util.HashMap<>();
            if (this.currentCartId != null) {
                payload.put("id", this.currentCartId);
            } else if (this.selectedUserCart != null && this.selectedUserCart.getId() != null
                    && this.selectedCartPair != null && this.selectedCartPair.equalsIgnoreCase(this.selectedUserCart.getNumerador())) {
                payload.put("id", this.selectedUserCart.getId());
            }
            payload.put("idUsuario", userId != null ? userId : 1);
            payload.put("idCuenta", this.selectedAccountId);
            payload.put("symbol", this.selectedCartPair);

            org.springframework.http.HttpEntity<java.util.Map<String, Object>> entity = new org.springframework.http.HttpEntity<>(payload, headers);
            restTemplate.postForEntity(backendUrl + "/api/v1/user-cart/borrar", entity, String.class);
            this.cartExistsInDb = false;
            this.currentCartId = null;
            this.cartOperar = false;
            loadUserCartList();
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_INFO,
                            "RIDER Eliminado", "Se eliminó el par " + this.selectedCartPair + " de RIDER."));
        } catch (Exception e) {
            log.error("Error borrando CART: {}", e.getMessage());
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_ERROR,
                            "Error al Borrar RIDER", e.getMessage()));
        }
    }

    public void onCartOperarToggle() {
        if (isReadOnly()) return;
        try {
            Integer userId = (securityBean != null && securityBean.getSelectedUserId() != null)
                    ? securityBean.getSelectedUserId()
                    : (securityBean != null ? securityBean.getIdUsuario() : 1);
            RestTemplate restTemplate = SHARED_REST_TEMPLATE;
            org.springframework.http.HttpHeaders headers = new org.springframework.http.HttpHeaders();
            headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);

            java.util.Map<String, Object> payload = new java.util.HashMap<>();
            if (this.currentCartId != null) {
                payload.put("id", this.currentCartId);
            } else if (this.selectedUserCart != null && this.selectedUserCart.getId() != null
                    && this.selectedCartPair != null && this.selectedCartPair.equalsIgnoreCase(this.selectedUserCart.getNumerador())) {
                payload.put("id", this.selectedUserCart.getId());
            }
            payload.put("idUsuario", userId != null ? userId : 1);
            payload.put("idCuenta", this.selectedAccountId);
            payload.put("symbol", this.selectedCartPair);
            payload.put("operar", this.cartOperar);

            org.springframework.http.HttpEntity<java.util.Map<String, Object>> entity = new org.springframework.http.HttpEntity<>(payload, headers);
            restTemplate.postForEntity(backendUrl + "/api/v1/user-cart/update-operar", entity, String.class);
            loadUserCartList();
            String estado = this.cartOperar ? "ACTIVADA" : "DESACTIVADA";
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_INFO,
                            "Generar Órdenes RIDER", "Generación de órdenes " + estado + " para " + this.selectedCartPair));
        } catch (Exception e) {
            log.error("Error actualizando operar en CART: {}", e.getMessage());
        }
    }

    public void loadCartActiveCycles() {
        this.cartActiveCycles = new ArrayList<>();
        if (this.selectedAccountId == null) return;
        loadAccountMarginHealth(this.selectedAccountId);
        try {
            RestTemplate restTemplate = SHARED_REST_TEMPLATE;
            String url = backendUrl + "/api/v1/trades/active-summary-cart/" + this.selectedAccountId;
            String resp = restTemplate.getForObject(url, String.class);
            if (resp != null && !resp.isEmpty()) {
                ObjectMapper mapper = SHARED_MAPPER;
                JsonNode arr = mapper.readTree(resp);
                if (arr.isArray()) {
                    for (JsonNode n : arr) {
                        ActiveCycleSummaryDto dto = new ActiveCycleSummaryDto();
                        dto.setHasActiveCycle(true);
                        dto.setSetup(n.path("setup").asText(""));
                        dto.setPairA(n.path("pairA").asText(""));
                        dto.setPairB("");
                        dto.setTotalOpenTrades(n.path("totalOpenTrades").asInt(0));
                        dto.setTotalPnl(n.path("totalPnl").asDouble(0.0));
                        dto.setTotalMargin(n.path("totalMargin").asDouble(0.0));
                        dto.setReturnPct(n.path("returnPct").asDouble(0.0));
                        dto.setAvgEntryPriceA(n.path("avgEntryPriceA").asDouble(0.0));
                        dto.setCurrentPriceA(n.path("currentPriceA").asDouble(0.0));
                        dto.setSizeA(n.path("sizeA").asDouble(0.0));
                        dto.setMarginA(n.path("marginA").asDouble(0.0));
                        dto.setPnlA(n.path("pnlA").asDouble(0.0));
                        dto.setDirA(n.path("dirA").asText("LARGO"));
                        dto.setFirstEntryDate(n.path("firstEntryDate").asText(""));
                        dto.setLastEntryDate(n.path("lastEntryDate").asText(""));

                        List<ActiveTradeItemDto> tList = new ArrayList<>();
                        if (n.has("trades") && n.path("trades").isArray()) {
                            for (JsonNode trNode : n.path("trades")) {
                                ActiveTradeItemDto ti = new ActiveTradeItemDto();
                                ti.setIdTrade(trNode.path("idTrade").asInt(0));
                                ti.setSymbol(trNode.path("symbol").asText(""));
                                ti.setDirection(trNode.path("direction").asText(""));
                                ti.setSize(trNode.path("size").asDouble(0.0));
                                ti.setEntryPrice(trNode.path("entryPrice").asDouble(0.0));
                                ti.setCurrentPrice(trNode.path("currentPrice").asDouble(0.0));
                                ti.setMargin(trNode.path("margin").asDouble(0.0));
                                ti.setPnl(trNode.path("pnl").asDouble(0.0));
                                ti.setOpenTime(trNode.path("openTime").asText(""));
                                ti.setStatus(trNode.path("status").asText("OPEN"));
                                if (trNode.hasNonNull("takeProfit")) ti.setTakeProfit(trNode.path("takeProfit").asDouble());
                                if (trNode.hasNonNull("stopLoss")) ti.setStopLoss(trNode.path("stopLoss").asDouble());
                                ti.setBreakEven(trNode.path("isBreakEven").asBoolean(false));
                                ti.setHasBe(trNode.path("hasBe").asBoolean(false));
                                if (trNode.hasNonNull("bePrice")) ti.setBePrice(trNode.path("bePrice").asDouble());
                                ti.setHasTsl(trNode.path("hasTsl").asBoolean(false));
                                if (trNode.hasNonNull("tslPrice")) ti.setTslPrice(trNode.path("tslPrice").asDouble());
                                tList.add(ti);
                            }
                        }
                        dto.setTrades(tList);

                        this.cartActiveCycles.add(dto);
                    }
                }
            }
            updateCartActiveCycleSummaryForSelectedPair();
        } catch (Exception e) {
            log.warn("Error cargando posiciones activas CART: {}", e.getMessage());
        }
    }

    private void updateCartActiveCycleSummaryForSelectedPair() {
        this.cartActiveCycleSummary = new ActiveCycleSummaryDto();
        if (this.cartActiveCycles != null && this.selectedCartPair != null) {
            String selClean = this.selectedCartPair.replaceAll("[^A-Za-z0-9]", "").toUpperCase();
            for (ActiveCycleSummaryDto c : this.cartActiveCycles) {
                String pairClean = c.getPairA() != null ? c.getPairA().replaceAll("[^A-Za-z0-9]", "").toUpperCase() : "";
                String setupClean = c.getSetup() != null ? c.getSetup().replaceAll("[^A-Za-z0-9]", "").toUpperCase() : "";
                if (selClean.equals(pairClean) || selClean.equals(setupClean)
                        || this.selectedCartPair.equalsIgnoreCase(c.getPairA())
                        || this.selectedCartPair.equalsIgnoreCase(c.getSetup())) {
                    this.cartActiveCycleSummary = c;
                    break;
                }
            }
        }
        if (this.cartActiveCycleSummary != null && this.cartActiveCycleSummary.isHasActiveCycle() && this.cartActiveCycleSummary.getTotalOpenTrades() > 0) {
            this.cartHasActiveTradesInDb = true;
        }
    }

    public boolean isCartHasActivePosition() {
        if (this.cartHasActiveTradesInDb) return true;
        if (this.cartActiveCycleSummary != null && this.cartActiveCycleSummary.isHasActiveCycle() && this.cartActiveCycleSummary.getTotalOpenTrades() > 0) {
            return true;
        }
        if (this.cartActiveCycles != null && this.selectedCartPair != null) {
            String selClean = this.selectedCartPair.replaceAll("[^A-Za-z0-9]", "").toUpperCase();
            for (ActiveCycleSummaryDto c : this.cartActiveCycles) {
                if (c != null && c.getTotalOpenTrades() > 0) {
                    String pairClean = c.getPairA() != null ? c.getPairA().replaceAll("[^A-Za-z0-9]", "").toUpperCase() : "";
                    String setupClean = c.getSetup() != null ? c.getSetup().replaceAll("[^A-Za-z0-9]", "").toUpperCase() : "";
                    if (selClean.equals(pairClean) || selClean.equals(setupClean)
                            || this.selectedCartPair.equalsIgnoreCase(c.getPairA())
                            || this.selectedCartPair.equalsIgnoreCase(c.getSetup())) {
                        return true;
                    }
                }
            }
        }
        return false;
    }

    public void loadCartRealTradesMovimientos() {
        try {
            if (this.selectedCartPair == null || this.selectedCartPair.trim().isEmpty()) {
                this.selectedCartPair = "EUR/USD";
            }
            if (this.cartRealTradesStartDate == null) {
                this.cartRealTradesStartDate = new java.util.Date(System.currentTimeMillis() - 7L * 24 * 3600 * 1000);
            }
            if (this.cartRealTradesEndDate == null) {
                this.cartRealTradesEndDate = new java.util.Date();
            }
            String encSym = java.net.URLEncoder.encode(this.selectedCartPair, "UTF-8");
            String encStrat = java.net.URLEncoder.encode("RIDER", "UTF-8");
            java.text.SimpleDateFormat sdf = new java.text.SimpleDateFormat("yyyy-MM-dd");
            String startParam = (this.cartRealTradesStartDate != null) ? ("&startDate=" + sdf.format(this.cartRealTradesStartDate)) : "";
            String endParam = (this.cartRealTradesEndDate != null) ? ("&endDate=" + sdf.format(this.cartRealTradesEndDate)) : "";
            String accParam = (this.selectedAccountId != null) ? ("&idCuenta=" + this.selectedAccountId) : "";
            String url = String.format("%s/api/v1/trades/movimientos/%s?pairB=%s&strategy=%s%s%s%s",
                    backendUrl, encSym, encSym, encStrat, accParam, startParam, endParam);
            RestTemplate restTemplate = SHARED_REST_TEMPLATE;
            String resp = restTemplate.getForObject(url, String.class);
            if (resp != null && !resp.isEmpty()) {
                ObjectMapper mapper = SHARED_MAPPER;
                JsonNode root = mapper.readTree(resp);
                JsonNode sNode = root.path("summary");
                RealTradesSummaryDto sum = new RealTradesSummaryDto();
                sum.setTotalTrades(sNode.path("totalTrades").asInt(0));
                sum.setOpenTrades(sNode.path("openTrades").asInt(0));
                sum.setClosedTrades(sNode.path("closedTrades").asInt(0));
                sum.setWinningTrades(sNode.path("winningTrades").asInt(0));
                sum.setLosingTrades(sNode.path("losingTrades").asInt(0));
                sum.setWinRate(sNode.path("winRate").asDouble(0.0));
                sum.setProfitFactor(sNode.path("profitFactor").asDouble(0.0));
                sum.setTotalPnl(sNode.path("totalPnl").asDouble(0.0));
                sum.setTotalCommission(sNode.path("totalCommission").asDouble(0.0));
                sum.setNetProfit(sNode.path("netProfit").asDouble(0.0));
                sum.setTotalReturnPct(sNode.path("totalReturnPct").asDouble(0.0));
                sum.setInitialCapital(sNode.path("initialCapital").asDouble(1000.0));
                sum.setCurrentCapital(sNode.path("currentCapital").asDouble(1000.0));
                sum.setTotalMarginUsed(sNode.path("totalMarginUsed").asDouble(0.0));
                sum.setAccountName(sNode.path("accountName").asText(""));
                sum.setTotalCycles(sNode.path("totalCycles").asInt(0));
                sum.setStartDate(sNode.path("startDate").asText("-"));
                sum.setEndDate(sNode.path("endDate").asText("-"));
                sum.setTotalDays(sNode.path("totalDays").asInt(0));
                sum.setAvgCycleHours(sNode.path("avgCycleHours").asDouble(0.0));
                sum.setAvgCycleDays(sNode.path("avgCycleDays").asDouble(0.0));
                sum.setRatioTimeframe(sNode.path("ratioTimeframe").asText(this.cartTimeframe));
                sum.setRatioEmaRapida(sNode.path("ratioEmaRapida").asInt(this.cartSmaPeriod != null ? this.cartSmaPeriod : 2));
                sum.setRatioOperar(sNode.path("ratioOperar").asBoolean(this.cartOperar));
                this.cartRealTradesSummary = sum;

                JsonNode eqNode = root.path("equityCurve");
                this.cartRealTradesEquityCurveJson = eqNode.isArray() ? mapper.writeValueAsString(eqNode) : "[]";

                List<RealTradeItemDto> items = new ArrayList<>();
                JsonNode tArr = root.path("trades");
                this.cartRealTradesJson = (tArr != null && tArr.isArray()) ? mapper.writeValueAsString(tArr) : "[]";
                int realEntryCounter = 1;
                double totalRealSize = 0.0;
                double totalRealCommission = 0.0;
                double totalRealPnl = 0.0;
                double totalRealNetPnl = 0.0;

                if (tArr != null && tArr.isArray()) {
                    for (JsonNode tn : tArr) {
                        if (tn.path("isSubtotal").asBoolean(false)) {
                            continue;
                        }
                        RealTradeItemDto item = new RealTradeItemDto();
                        item.setIdTrade(tn.path("idTrade").asInt(0));
                        item.setTicketId(tn.path("ticketId").asText(""));
                        item.setSymbol(tn.path("symbol").asText(this.selectedCartPair));
                        item.setDirection(tn.path("direction").asText("LARGO"));
                        item.setStatus(tn.path("status").asText("CLOSED"));
                        double sz = tn.path("size").asDouble(0.0);
                        item.setSize(sz);
                        totalRealSize += sz;
                        if (!tn.path("entryPrice").isNull()) item.setEntryPrice(tn.path("entryPrice").asDouble());
                        if (!tn.path("exitPrice").isNull()) item.setExitPrice(tn.path("exitPrice").asDouble());
                        item.setOpenTime(tn.path("openTime").asText(""));
                        item.setCloseTime(tn.path("closeTime").asText(""));
                        double comm = tn.path("commission").asDouble(0.0);
                        item.setCommission(comm);
                        totalRealCommission += comm;
                        double pnl = tn.path("pnl").asDouble(0.0);
                        item.setPnl(pnl);
                        totalRealPnl += pnl;
                        double netPnl = tn.path("netPnl").asDouble(0.0);
                        item.setNetPnl(netPnl);
                        totalRealNetPnl += netPnl;
                        item.setCycleNum(realEntryCounter++);
                        item.setIsSubtotal(false);
                        items.add(item);
                    }
                }

                // Normalizar volumen por símbolo para colorear Verde (mínimo) -> Amarillo -> Rojo (máximo)
                double minVol = Double.MAX_VALUE;
                double maxVol = -Double.MAX_VALUE;
                for (RealTradeItemDto it : items) {
                    if (it.isSubtotal()) continue;
                    double v = it.getSize();
                    if (v < minVol) minVol = v;
                    if (v > maxVol) maxVol = v;
                }
                if (minVol != Double.MAX_VALUE && maxVol != -Double.MAX_VALUE) {
                    double volDiff = maxVol - minVol;
                    for (RealTradeItemDto it : items) {
                        if (it.isSubtotal()) continue;
                        double ratio = (volDiff > 1e-6) ? Math.max(0.0, Math.min(1.0, (it.getSize() - minVol) / volDiff)) : 0.0;
                        it.setVolumeRatio(ratio);
                        // Escala térmica unificada de 5 colores: Azul rey (#2563eb) -> Verde (#22c55e) -> Amarillo (#eab308) -> Naranja (#f97316) -> Rojo (#dc2626)
                        int r, g, b;
                        if (ratio <= 0.25) {
                            double localT = ratio / 0.25;
                            r = (int) Math.round(37 + (34 - 37) * localT);
                            g = (int) Math.round(99 + (197 - 99) * localT);
                            b = (int) Math.round(235 + (94 - 235) * localT);
                        } else if (ratio <= 0.50) {
                            double localT = (ratio - 0.25) / 0.25;
                            r = (int) Math.round(34 + (234 - 34) * localT);
                            g = (int) Math.round(197 + (179 - 197) * localT);
                            b = (int) Math.round(94 + (8 - 94) * localT);
                        } else if (ratio <= 0.75) {
                            double localT = (ratio - 0.50) / 0.25;
                            r = (int) Math.round(234 + (249 - 234) * localT);
                            g = (int) Math.round(179 + (115 - 179) * localT);
                            b = (int) Math.round(8 + (22 - 8) * localT);
                        } else {
                            double localT = (ratio - 0.75) / 0.25;
                            r = (int) Math.round(249 + (220 - 249) * localT);
                            g = (int) Math.round(115 + (38 - 115) * localT);
                            b = (int) Math.round(22 + (38 - 22) * localT);
                        }
                        String hexColor = String.format("#%02x%02x%02x", r, g, b);
                        it.setVolumeColor(hexColor);
                        it.setVolumeBgColor(String.format(java.util.Locale.US, "rgba(%d, %d, %d, 0.12)", r, g, b));
                        it.setVolumeBorderColor(String.format(java.util.Locale.US, "rgba(%d, %d, %d, 0.40)", r, g, b));
                    }
                }

                // Fila de TOTAL consolidado para Hechos
                if (!items.isEmpty()) {
                    RealTradeItemDto totalRow = new RealTradeItemDto();
                    totalRow.setIsSubtotal(true);
                    totalRow.setStrategy("TOTAL");
                    totalRow.setTicketId("TOTAL");
                    totalRow.setSymbol("TOTAL");
                    totalRow.setDirection("");
                    totalRow.setStatus("");
                    totalRow.setSize(totalRealSize);
                    totalRow.setTradeCount(items.size());
                    totalRow.setCommission(totalRealCommission);
                    totalRow.setPnl(totalRealPnl);
                    totalRow.setNetPnl(totalRealNetPnl);
                    totalRow.setCycleNum(0);
                    items.add(totalRow);
                }

                this.cartRealTradesList = items;
            }
        } catch (Exception e) {
            log.warn("Error cargando movimientos reales de CART: {}", e.getMessage());
        }
    }

    // =========================================================================
    // ALIASES RIDER (Mapeo a estrategia RIDER para compatibilidad y semántica)
    // =========================================================================
    public void guardarRider() { guardarCart(); }
    public void borrarRider() { borrarCart(); }
    public void analyzeRiderPair() { analyzeCartPair(); }
    public void onRiderOperarToggle() { onCartOperarToggle(); }
    public void onRiderSymbolChange() { onCartSymbolChange(); }
    public void onSelectUserRider(UserRatioDto riderDto) { onSelectUserCart(riderDto); }
    public void onSelectUserRiderBySymbol(String symbol) { onSelectUserCartBySymbol(symbol); }
    public void applyOptimalRiderHours() { applyOptimalCartHours(); }
    public void loadRiderActiveCycles() { loadCartActiveCycles(); }
    public void closeRiderPosition(String symbol) { closeCartPosition(symbol); }
    public String getRiderCalibrationTabTitle() { return getCartCalibrationTabTitle(); }
    public boolean isRiderEditBlocked() { return isCartEditBlocked(); }
    public List<UserRatioDto> getUserRiderList() { return getUserCartList(); }
    public void setUserRiderList(List<UserRatioDto> list) { setUserCartList(list); }
    public UserRatioDto getSelectedUserRider() { return getSelectedUserCart(); }
    public void setSelectedUserRider(UserRatioDto selected) { setSelectedUserCart(selected); }
    public Integer getCurrentRiderId() { return getCurrentCartId(); }
    public void setCurrentRiderId(Integer id) { setCurrentCartId(id); }
    public String getSelectedRiderPair() { return getSelectedCartPair(); }
    public void setSelectedRiderPair(String pair) { setSelectedCartPair(pair); }
    public List<ActiveCycleSummaryDto> getRiderActiveCycles() { return getCartActiveCycles(); }
    public ActiveCycleSummaryDto getRiderActiveCycleSummary() { return getCartActiveCycleSummary(); }

    // =========================================================================
    // METODOS Y GETTERS/SETTERS PARA ESTRATEGIA SNIPER
    // =========================================================================

    public int getActiveSniperTabIndex() { return activeSniperTabIndex; }
    public void setActiveSniperTabIndex(int activeSniperTabIndex) { this.activeSniperTabIndex = activeSniperTabIndex; }
    public String getActiveSniperAccordionIndex() { return activeSniperAccordionIndex; }
    public void setActiveSniperAccordionIndex(String activeSniperAccordionIndex) { this.activeSniperAccordionIndex = activeSniperAccordionIndex; }

    public void onSniperTabChange(org.primefaces.event.TabChangeEvent event) {
        if (event != null && event.getComponent() instanceof org.primefaces.component.tabview.TabView) {
            org.primefaces.component.tabview.TabView tv = (org.primefaces.component.tabview.TabView) event.getComponent();
            this.activeSniperTabIndex = tv.getActiveIndex();
            if (this.activeSniperTabIndex == 3) {
                loadSniperRealTradesMovimientos();
            }
        }
    }

    public void onSniperAccordionTabChange(org.primefaces.event.TabChangeEvent event) {
        if (event != null && event.getComponent() instanceof org.primefaces.component.accordionpanel.AccordionPanel) {
            org.primefaces.component.accordionpanel.AccordionPanel ap = (org.primefaces.component.accordionpanel.AccordionPanel) event.getComponent();
            this.activeSniperAccordionIndex = ap.getActiveIndex();
            if ("2".equals(this.activeSniperAccordionIndex)) {
                loadSniperActiveCycles();
            }
        }
    }

    public List<UserRatioDto> getUserSniperList() {
        sortSec1ByPlaDescThenAlpha(userSniperList);
        return userSniperList;
    }
    public void setUserSniperList(List<UserRatioDto> userSniperList) { this.userSniperList = userSniperList; }

    public long getNuevasRecomendacionesRatiosCount() {
        if (this.userRatiosList == null) return 0;
        return this.userRatiosList.stream().filter(UserRatioDto::isNuevaRecomendacion).count();
    }

    public long getNuevasRecomendacionesCartCount() {
        if (this.userCartList == null) return 0;
        return this.userCartList.stream().filter(UserRatioDto::isNuevaRecomendacion).count();
    }

    public long getNuevasRecomendacionesSniperCount() {
        if (this.userSniperList == null) return 0;
        return this.userSniperList.stream().filter(UserRatioDto::isNuevaRecomendacion).count();
    }

    public void marcarRecomendacionRevisada(String strategy, Integer id) {
        if (id == null || strategy == null) return;
        try {
            RestTemplate restTemplate = SHARED_REST_TEMPLATE;
            org.springframework.http.HttpHeaders headers = new org.springframework.http.HttpHeaders();
            headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);
            java.util.Map<String, Object> payload = new java.util.HashMap<>();
            payload.put("strategy", strategy);
            payload.put("id", id);
            org.springframework.http.HttpEntity<java.util.Map<String, Object>> entity = new org.springframework.http.HttpEntity<>(payload, headers);
            restTemplate.postForEntity(backendUrl + "/api/v1/recommendations/marcar-revisada", entity, String.class);
            log.info("Recomendación #{}-{} marcada como REVISADA en backend", strategy, id);
        } catch (Exception e) {
            log.warn("Error al marcar recomendación como revisada ({}-{}): {}", strategy, id, e.getMessage());
        }
    }
    public UserRatioDto getSelectedUserSniper() { return selectedUserSniper; }
    public void setSelectedUserSniper(UserRatioDto selectedUserSniper) { this.selectedUserSniper = selectedUserSniper; }
    public Integer getCurrentSniperId() { return currentSniperId; }
    public void setCurrentSniperId(Integer currentSniperId) { this.currentSniperId = currentSniperId; }
    public boolean isSniperExistsInDb() { return sniperExistsInDb; }
    public void setSniperExistsInDb(boolean sniperExistsInDb) { this.sniperExistsInDb = sniperExistsInDb; }
    public boolean isSniperHasActiveTradesInDb() { return sniperHasActiveTradesInDb; }
    public void setSniperHasActiveTradesInDb(boolean sniperHasActiveTradesInDb) { this.sniperHasActiveTradesInDb = sniperHasActiveTradesInDb; }

    public boolean isSniperEditBlocked() {
        if (isReadOnly()) {
            return true;
        }
        return this.sniperHasActiveTradesInDb
                || (this.selectedUserSniper != null && Boolean.TRUE.equals(this.selectedUserSniper.getHasOpenTrades()));
    }

    public boolean getSniperEditBlocked() {
        return isSniperEditBlocked();
    }

    public String getSniperCalibrationTabTitle() {
        return (currentSniperId != null && currentSniperId > 0)
                ? ("2. Calibración " + currentSniperId + " (" + selectedSniperPair + ")")
                : ("2. Calibración (" + selectedSniperPair + ")");
    }

    public String getSelectedSniperPair() { return selectedSniperPair; }
    public void setSelectedSniperPair(String selectedSniperPair) { this.selectedSniperPair = selectedSniperPair; }
    public String getSniperTimeframe() { return sniperTimeframe != null ? sniperTimeframe.trim().toLowerCase() : "15min"; }
    public void setSniperTimeframe(String sniperTimeframe) { this.sniperTimeframe = (sniperTimeframe != null) ? sniperTimeframe.trim().toLowerCase() : "15min"; }
    public String getSniperTimeframeLabel() {
        if (sniperTimeframe == null || sniperTimeframe.trim().isEmpty()) {
            return "15 Minutos";
        }
        String tf = sniperTimeframe.trim().toLowerCase();
        if ("1min".equals(tf) || "1m".equals(tf)) return "1 Minuto";
        if ("5min".equals(tf) || "5m".equals(tf)) return "5 Minutos";
        if ("15min".equals(tf) || "15m".equals(tf)) return "15 Minutos";
        if ("30min".equals(tf) || "30m".equals(tf)) return "30 Minutos";
        if ("1h".equals(tf) || "60min".equals(tf)) return "1 Hora";
        if ("2h".equals(tf)) return "2 Horas";
        if ("4h".equals(tf)) return "4 Horas";
        if ("1d".equals(tf) || "d".equals(tf)) return "1 Día";
        return sniperTimeframe;
    }
    public Integer getSniperDaysBack() { return sniperDaysBack != null ? sniperDaysBack : 180; }
    public void setSniperDaysBack(Integer sniperDaysBack) { this.sniperDaysBack = sniperDaysBack; }
    public Double getSniperMinConfidence() { return sniperMinConfidence != null ? sniperMinConfidence : 75.0; }
    public void setSniperMinConfidence(Double sniperMinConfidence) { this.sniperMinConfidence = sniperMinConfidence; }
    public Double getSniperMinRr() { return sniperMinRr != null ? sniperMinRr : 1.2; }
    public void setSniperMinRr(Double sniperMinRr) { this.sniperMinRr = sniperMinRr; }
    public Double getSniperMaxRr() { return sniperMaxRr != null ? sniperMaxRr : 1.5; }
    public void setSniperMaxRr(Double sniperMaxRr) { this.sniperMaxRr = sniperMaxRr; }
    public boolean isSniperOperar() { return sniperOperar; }
    public void setSniperOperar(boolean sniperOperar) { this.sniperOperar = sniperOperar; }
    public String getSniperAccionCierre() { return sniperAccionCierre != null ? sniperAccionCierre : "Continua"; }
    public void setSniperAccionCierre(String sniperAccionCierre) { this.sniperAccionCierre = sniperAccionCierre; }
    public String getSniperTipoCierre() { return sniperTipoCierre != null ? sniperTipoCierre : "Estructural"; }
    public void setSniperTipoCierre(String sniperTipoCierre) { this.sniperTipoCierre = sniperTipoCierre; }
    public boolean isSniperUsarBreakEven() { return sniperUsarBreakEven; }
    public void setSniperUsarBreakEven(boolean sniperUsarBreakEven) { this.sniperUsarBreakEven = sniperUsarBreakEven; }
    public boolean isSniperUsarTSL() { return sniperUsarTSL; }
    public void setSniperUsarTSL(boolean sniperUsarTSL) { this.sniperUsarTSL = sniperUsarTSL; }

    public void onSniperBreakEvenChange() {
        log.info("▶ SNIPER BreakEven cambiado a: {} para {} (Cuenta: {})", this.sniperUsarBreakEven, this.selectedSniperPair, this.selectedAccountId);
        actualizarSniperBeTsl();
        analyzeSniperPair();
    }

    public void onSniperTslChange() {
        log.info("▶ SNIPER TSL cambiado a: {} para {} (Cuenta: {})", this.sniperUsarTSL, this.selectedSniperPair, this.selectedAccountId);
        actualizarSniperBeTsl();
        analyzeSniperPair();
    }

    public void actualizarSniperBeTsl() {
        try {
            if (this.selectedSniperPair == null || this.selectedSniperPair.trim().isEmpty()) return;

            Integer userId = (securityBean != null && securityBean.getSelectedUserId() != null)
                    ? securityBean.getSelectedUserId()
                    : (securityBean != null ? securityBean.getIdUsuario() : 1);
            if (userId == null) userId = 1;

            if (this.selectedAccountId == null && this.userAccountsCombo != null && !this.userAccountsCombo.isEmpty()) {
                this.selectedAccountId = this.userAccountsCombo.get(0).getIdCuenta();
            }

            RestTemplate restTemplate = SHARED_REST_TEMPLATE;
            org.springframework.http.HttpHeaders headers = new org.springframework.http.HttpHeaders();
            headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);

            java.util.Map<String, Object> payload = new java.util.HashMap<>();
            payload.put("idUsuario", userId);
            payload.put("idCuenta", this.selectedAccountId);
            payload.put("symbol", this.selectedSniperPair);
            payload.put("usarBreakEven", this.sniperUsarBreakEven);
            payload.put("usarTSL", this.sniperUsarTSL);

            org.springframework.http.HttpEntity<java.util.Map<String, Object>> requestEntity = new org.springframework.http.HttpEntity<>(payload, headers);
            String url = backendUrl + "/api/v1/user-sniper/update-be-tsl";
            org.springframework.http.ResponseEntity<String> response = restTemplate.postForEntity(url, requestEntity, String.class);
            if (response.getStatusCode().is2xxSuccessful()) {
                loadUserSniperList();
                javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                        new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_INFO,
                                "SNIPER", "BE y TSL actualizados para " + this.selectedSniperPair + " (BE: " + (this.sniperUsarBreakEven ? "ON" : "OFF") + ", TSL: " + (this.sniperUsarTSL ? "ON" : "OFF") + ")"));
            }
        } catch (Exception e) {
            log.error("Error al actualizar SNIPER BE/TSL: {}", e.getMessage());
        }
    }
    public boolean isSniperFiltroHorario() { return sniperFiltroHorario; }
    public void setSniperFiltroHorario(boolean sniperFiltroHorario) { this.sniperFiltroHorario = sniperFiltroHorario; }
    public String getSniperHoraInicio() { return sniperHoraInicio != null ? sniperHoraInicio : "08:00"; }
    public void setSniperHoraInicio(String sniperHoraInicio) { this.sniperHoraInicio = sniperHoraInicio; }
    public String getSniperHoraFin() { return sniperHoraFin != null ? sniperHoraFin : "16:00"; }
    public void setSniperHoraFin(String sniperHoraFin) { this.sniperHoraFin = sniperHoraFin; }
    public String getSniperHoraInicio2() { return sniperHoraInicio2 != null ? sniperHoraInicio2 : ""; }
    public void setSniperHoraInicio2(String sniperHoraInicio2) { this.sniperHoraInicio2 = sniperHoraInicio2; }
    public String getSniperHoraFin2() { return sniperHoraFin2 != null ? sniperHoraFin2 : ""; }
    public void setSniperHoraFin2(String sniperHoraFin2) { this.sniperHoraFin2 = sniperHoraFin2; }

    public Double getSniperMultiplicadorRiesgo() { return sniperMultiplicadorRiesgo != null ? sniperMultiplicadorRiesgo : 1.0; }
    public void setSniperMultiplicadorRiesgo(Double sniperMultiplicadorRiesgo) { this.sniperMultiplicadorRiesgo = sniperMultiplicadorRiesgo; }

    public Double getSelectedAccountRiesgoPorOperacion() {
        if (selectedAccountId != null && userAccountsCombo != null) {
            for (UserAccountDto acc : userAccountsCombo) {
                if (acc.getIdCuenta() != null && acc.getIdCuenta().equals(selectedAccountId)) {
                    if (acc.getRiesgoPorOperacion() != null && acc.getRiesgoPorOperacion() > 0) {
                        return acc.getRiesgoPorOperacion();
                    }
                }
            }
        }
        return 1.0;
    }

    public Double getSniperRiesgoEfectivoPct() {
        double base = getSelectedAccountRiesgoPorOperacion();
        double mult = this.sniperMultiplicadorRiesgo != null ? this.sniperMultiplicadorRiesgo : 1.0;
        return Math.round(base * mult * 100.0) / 100.0;
    }

    public String getFormattedSniperRiesgoEfectivoPct() {
        return String.format(java.util.Locale.US, "%.2f", getSniperRiesgoEfectivoPct());
    }

    public String getSniperHistoryJson() { return sniperHistoryJson != null ? sniperHistoryJson : "[]"; }
    public void setSniperHistoryJson(String sniperHistoryJson) { this.sniperHistoryJson = sniperHistoryJson; }
    public String getSniperActiveTradesJson() {
        if (sniperActiveTradesJson != null && !sniperActiveTradesJson.trim().isEmpty()
                && !sniperActiveTradesJson.equals("null") && !sniperActiveTradesJson.equals("[]")) {
            return sniperActiveTradesJson;
        }
        if (sniperActiveCycleSummary != null && sniperActiveCycleSummary.isHasActiveCycle()
                && sniperActiveCycleSummary.getTradesJson() != null && !sniperActiveCycleSummary.getTradesJson().equals("[]")) {
            return sniperActiveCycleSummary.getTradesJson();
        }
        return "[]";
    }
    public void setSniperActiveTradesJson(String sniperActiveTradesJson) {
        // No-op para compatibilidad con JSF Update Model phase y evitar retener operaciones viejas entre cambios de pares
    }
    public String getSniperActiveCycleSummaryJson() { return sniperActiveCycleSummaryJson != null ? sniperActiveCycleSummaryJson : "{}"; }
    public void setSniperActiveCycleSummaryJson(String sniperActiveCycleSummaryJson) { this.sniperActiveCycleSummaryJson = sniperActiveCycleSummaryJson; }

    public List<ActiveCycleSummaryDto> getSniperActiveCycles() { return sniperActiveCycles; }
    public ActiveCycleSummaryDto getSniperActiveCycleSummary() { return sniperActiveCycleSummary; }

    public List<RealTradeItemDto> getSniperRealTradesList() { return sniperRealTradesList; }
    public RealTradesSummaryDto getSniperRealTradesSummary() { return sniperRealTradesSummary; }
    public String getSniperRealTradesEquityCurveJson() { return sniperRealTradesEquityCurveJson; }
    public String getSniperRealTradesJson() { return sniperRealTradesJson != null ? sniperRealTradesJson : "[]"; }
    public void setSniperRealTradesJson(String sniperRealTradesJson) { this.sniperRealTradesJson = sniperRealTradesJson; }
    public java.util.Date getSniperRealTradesStartDate() { return sniperRealTradesStartDate; }
    public void setSniperRealTradesStartDate(java.util.Date sniperRealTradesStartDate) { this.sniperRealTradesStartDate = sniperRealTradesStartDate; }
    public java.util.Date getSniperRealTradesEndDate() { return sniperRealTradesEndDate; }
    public void setSniperRealTradesEndDate(java.util.Date sniperRealTradesEndDate) { this.sniperRealTradesEndDate = sniperRealTradesEndDate; }

    public String getSniperBtHistoryJson() { return sniperBtHistoryJson != null ? sniperBtHistoryJson : "[]"; }
    public void setSniperBtHistoryJson(String sniperBtHistoryJson) { this.sniperBtHistoryJson = sniperBtHistoryJson; }
    public String getSniperBtTradesJson() { return sniperBtTradesJson != null ? sniperBtTradesJson : "[]"; }
    public void setSniperBtTradesJson(String sniperBtTradesJson) { this.sniperBtTradesJson = sniperBtTradesJson; }
    public String getSniperBtEquityCurveJson() { return sniperBtEquityCurveJson != null ? sniperBtEquityCurveJson : "[]"; }
    public void setSniperBtEquityCurveJson(String sniperBtEquityCurveJson) { this.sniperBtEquityCurveJson = sniperBtEquityCurveJson; }
    public List<SignalTradeDto> getSniperBtTradesList() { return sniperBtTradesList; }
    public void setSniperBtTradesList(List<SignalTradeDto> sniperBtTradesList) { this.sniperBtTradesList = sniperBtTradesList; }
    public SignalBacktestMetricsDto getSniperBtMetrics() { return sniperBtMetrics; }
    public void setSniperBtMetrics(SignalBacktestMetricsDto sniperBtMetrics) { this.sniperBtMetrics = sniperBtMetrics; }
    public String getSniperBtStartDate() { return sniperBtStartDate; }
    public void setSniperBtStartDate(String sniperBtStartDate) { this.sniperBtStartDate = sniperBtStartDate; }
    public String getSniperBtEndDate() { return sniperBtEndDate; }
    public void setSniperBtEndDate(String sniperBtEndDate) { this.sniperBtEndDate = sniperBtEndDate; }
    public Integer getSniperBtTotalBars() { return sniperBtTotalBars; }
    public void setSniperBtTotalBars(Integer sniperBtTotalBars) { this.sniperBtTotalBars = sniperBtTotalBars; }
    public Integer getSniperBtTotalDays() { return sniperBtTotalDays; }
    public void setSniperBtTotalDays(Integer sniperBtTotalDays) { this.sniperBtTotalDays = sniperBtTotalDays; }
    public Double getSniperBtInitialCapital() { return sniperBtInitialCapital; }
    public void setSniperBtInitialCapital(Double sniperBtInitialCapital) { this.sniperBtInitialCapital = sniperBtInitialCapital; }
    public Double getSniperBtAllocationPct() { return sniperBtAllocationPct; }
    public void setSniperBtAllocationPct(Double sniperBtAllocationPct) { this.sniperBtAllocationPct = sniperBtAllocationPct; }

    public String getFormattedSniperBtTotalBars() { return String.format(java.util.Locale.US, "%,d", sniperBtTotalBars != null ? sniperBtTotalBars : 0); }
    public String getFormattedSniperBtTotalDays() { return String.format(java.util.Locale.US, "%,d", sniperBtTotalDays != null ? sniperBtTotalDays : 0); }
    public String getFormattedSniperBtInitialCapital() { return String.format(java.util.Locale.US, "%,.2f", sniperBtInitialCapital != null ? sniperBtInitialCapital : 1000.0); }
    public String getFormattedSniperBtAllocationPct() { return String.format(java.util.Locale.US, "%.1f", sniperBtAllocationPct != null ? sniperBtAllocationPct : 1.0); }
    public String getFormattedSniperBtFinalCapital() { return String.format(java.util.Locale.US, "%,.2f", sniperBtMetrics != null ? sniperBtMetrics.getFinalCapital() : 1000.0); }
    public String getFormattedSniperBtTotalPnl() { return String.format(java.util.Locale.US, "%,.2f", sniperBtMetrics != null ? sniperBtMetrics.getNetProfit() : 0.0); }

    public void initSniperState() {
        try {
            String prevAccordion = this.activeSniperAccordionIndex;
            Integer prevSniperId = (this.selectedUserSniper != null && this.selectedUserSniper.getId() != null)
                    ? this.selectedUserSniper.getId()
                    : this.currentSniperId;
            String prevSymbol = this.selectedSniperPair;

            loadUserSniperList();
            loadSniperActiveCycles();

            if (this.userSniperList != null && !this.userSniperList.isEmpty()) {
                UserRatioDto targetSniper = null;
                if (prevSniperId != null) {
                    for (UserRatioDto u : this.userSniperList) {
                        if (prevSniperId.equals(u.getId())) {
                            targetSniper = u;
                            break;
                        }
                    }
                }
                if (targetSniper == null && prevSymbol != null && !prevSymbol.trim().isEmpty()) {
                    for (UserRatioDto u : this.userSniperList) {
                        if (prevSymbol.equalsIgnoreCase(u.getNumerador())) {
                            targetSniper = u;
                            break;
                        }
                    }
                }
                if (targetSniper == null) {
                    targetSniper = this.userSniperList.get(0);
                }
                onSelectUserSniper(targetSniper);
                if (prevAccordion != null && !prevAccordion.trim().isEmpty()) {
                    this.activeSniperAccordionIndex = prevAccordion;
                }
            } else {
                if (this.selectedSniperPair == null || this.selectedSniperPair.trim().isEmpty()) {
                    this.selectedSniperPair = (this.selectedPair != null && !this.selectedPair.isEmpty()) ? this.selectedPair : "EUR/USD";
                }
                this.sniperExistsInDb = false;
                this.currentSniperId = null;
                this.sniperOperar = false;
                analyzeSniperPair();
                loadSniperRealTradesMovimientos();
            }
        } catch (Exception e) {
            log.warn("Error inicializando estado de SNIPER: {}", e.getMessage());
        }
    }

    public void loadUserSniperList() {
        try {
            Integer userId = (securityBean != null && securityBean.getSelectedUserId() != null)
                    ? securityBean.getSelectedUserId()
                    : (securityBean != null ? securityBean.getIdUsuario() : 1);
            if (userId == null) userId = 1;

            RestTemplate restTemplate = SHARED_REST_TEMPLATE;
            ObjectMapper mapper = SHARED_MAPPER;
            String url = backendUrl + "/api/v1/user-sniper/" + userId + (selectedAccountId != null ? "?idCuenta=" + selectedAccountId : "");
            String responseStr = restTemplate.getForObject(url, String.class);
            List<UserRatioDto> list = new ArrayList<>();
            if (responseStr != null && !responseStr.isEmpty()) {
                JsonNode rootNode = mapper.readTree(responseStr);
                if (rootNode.isArray()) {
                    for (JsonNode item : rootNode) {
                        UserRatioDto dto = new UserRatioDto();
                        dto.setId(item.path("id").asInt(0));
                        dto.setIdUsuario(item.path("idUsuario").asInt(userId));
                        dto.setIdCuenta(item.path("idCuenta").asInt(selectedAccountId != null ? selectedAccountId : 1));
                        String sym = item.path("symbol").asText(item.path("numerador").asText("EUR/USD"));
                        dto.setNumerador(sym);
                        dto.setDenominador("");
                        dto.setTemporalidad(item.path("Temporalidad").asText("15min"));
                        dto.setPeriodo(item.path("periodo").asInt(180));
                        dto.setMinConfidence(item.path("minConfidence").asDouble(75.0));
                        dto.setMinRr(item.path("minRr").asDouble(1.2));
                        dto.setMaxRr(item.path("maxRr").asDouble(1.5));
                        dto.setOperar(item.path("operar").asBoolean(true));
                        dto.setHasOpenTrades(item.path("hasOpenTrades").asBoolean(false));
                        dto.setAccionCierre(item.path("accionCierre").asText("Continua"));
                        dto.setTipoCierre(item.path("tipoCierre").asText("Estructural"));
                        dto.setModoEntrada(item.path("modoEntrada").asText("OB_RETEST"));
                        dto.setUsarBreakEven(item.path("usarBreakEven").asBoolean(true));
                        dto.setUsarTSL(item.path("usarTSL").asBoolean(false));
                        dto.setFiltroHorario(item.path("filtroHorario").asBoolean(true));
                        String rawH2 = item.path("horaInicio2").asText("");
                        dto.setHoraInicio2("null".equalsIgnoreCase(rawH2) ? "" : rawH2);
                        String rawHf2 = item.path("horaFin2").asText("");
                        dto.setHoraFin2("null".equalsIgnoreCase(rawHf2) ? "" : rawHf2);
                        dto.setMultiplicadorRiesgo(item.path("multiplicadorRiesgo").asDouble(1.0));
                        dto.setOrigen(item.path("origen").asText("MANUAL"));
                        dto.setEstadoRecomendacion(item.path("estadoRecomendacion").asText("MANUAL"));
                        dto.setFechaRecomendacion(item.path("fechaRecomendacion").asText(null));
                        dto.setPnlPct(item.path("pnlPct").asDouble(0.0));
                        dto.setTotalWeekMargin(item.path("totalWeekMargin").asDouble(0.0));
                        dto.setCompatible(item.path("compatible").asBoolean(true));
                        dto.setInsufficientCapital(item.path("insufficientCapital").asBoolean(false));
                        dto.setInsufficientCapitalReason(item.path("insufficientCapitalReason").asText(""));
                        dto.setLossUsdAlert(item.path("lossUsdAlert").asBoolean(false));
                        dto.setLossUsdLimit(item.path("lossUsdLimit").asDouble(0.0));
                        dto.setPorcentajePerdida(item.path("porcentajePerdida").asDouble(1.5));
                        dto.setPriorityRank(item.path("priorityRank").asInt(999999));
                        dto.setIncompatibleReason(item.path("incompatibleReason").asText(""));
                        dto.setNetProfit(item.path("netProfit").asDouble(0.0));
                        dto.setOpenPnl(item.path("openPnl").asDouble(0.0));
                        dto.setClosedTrades(item.path("closedTrades").asInt(0));
                        dto.setOpenTrades(item.path("openTrades").asInt(0));
                        dto.setWinningTrades(item.path("winningTrades").asInt(0));
                        dto.setWinRate(item.path("winRate").asDouble(0.0));
                        list.add(dto);
                    }
                }
            }
            sortSec1ByPlaDescThenAlpha(list);
            this.userSniperList = list;
            log.info("Cargados {} pares de SNIPER para el usuario {}", list.size(), userId);
        } catch (Exception e) {
            log.error("Error cargando lista de pares SNIPER: {}", e.getMessage(), e);
        }
    }

    public void onSniperRowSelect(org.primefaces.event.SelectEvent<UserRatioDto> event) {
        if (event != null && event.getObject() != null) {
            onSelectUserSniper(event.getObject());
        }
    }

    public void onSelectUserSniper(UserRatioDto dto) {
        if (dto == null) return;
        if (dto.isNuevaRecomendacion()) {
            marcarRecomendacionRevisada("SNIPER", dto.getId());
            dto.setEstadoRecomendacion("REVISADA");
        }
        this.selectedUserSniper = dto;
        this.currentSniperId = dto.getId();
        if (dto.getIdCuenta() != null) {
            this.selectedAccountId = dto.getIdCuenta();
        }
        this.selectedSniperPair = dto.getNumerador();
        this.sniperTimeframe = dto.getTemporalidad() != null ? dto.getTemporalidad() : "15min";
        this.sniperDaysBack = dto.getPeriodo() != null ? dto.getPeriodo() : 180;
        this.sniperMinConfidence = dto.getMinConfidence() != null ? dto.getMinConfidence() : 75.0;
        this.sniperMinRr = dto.getMinRr() != null ? dto.getMinRr() : 1.2;
        this.sniperMaxRr = dto.getMaxRr() != null ? dto.getMaxRr() : 1.5;
        this.sniperOperar = Boolean.TRUE.equals(dto.getOperar());
        this.sniperAccionCierre = dto.getAccionCierre() != null ? dto.getAccionCierre() : "Continua";
        this.sniperTipoCierre = dto.getTipoCierre() != null ? dto.getTipoCierre() : "Estructural";
        this.sniperUsarBreakEven = dto.getUsarBreakEven() != null ? dto.getUsarBreakEven() : true;
        this.sniperUsarTSL = dto.getUsarTSL() != null ? dto.getUsarTSL() : false;
        this.sniperFiltroHorario = dto.getFiltroHorario() != null ? dto.getFiltroHorario() : true;
        this.sniperHoraInicio = dto.getHoraInicio() != null ? dto.getHoraInicio() : "08:00";
        this.sniperHoraFin = dto.getHoraFin() != null ? dto.getHoraFin() : "16:00";
        this.sniperHoraInicio2 = dto.getHoraInicio2() != null ? dto.getHoraInicio2() : "";
        this.sniperHoraFin2 = dto.getHoraFin2() != null ? dto.getHoraFin2() : "";
        this.sniperMultiplicadorRiesgo = dto.getMultiplicadorRiesgo() != null ? dto.getMultiplicadorRiesgo() : 1.0;
        this.sniperExistsInDb = true;
        this.sniperHasActiveTradesInDb = Boolean.TRUE.equals(dto.getHasOpenTrades());
        this.sniperActiveTradesJson = "[]";
        this.sniperActiveCycleSummary = new ActiveCycleSummaryDto();
        if (this.activeSniperAccordionIndex == null) {
            this.activeSniperAccordionIndex = "0";
        }
        loadSniperActiveCycles();
        analyzeSniperPair();
        loadSniperRealTradesMovimientos();
    }

    public void onSelectUserSniperBySymbol(String symbol) {
        if (symbol == null || symbol.trim().isEmpty()) return;
        if (this.userSniperList != null) {
            for (UserRatioDto u : this.userSniperList) {
                if (symbol.equalsIgnoreCase(u.getNumerador()) || symbol.equalsIgnoreCase(u.getDenominador())) {
                    onSelectUserSniper(u);
                    return;
                }
            }
        }
        this.selectedSniperPair = symbol;
        this.sniperExistsInDb = false;
        analyzeSniperPair();
        loadSniperRealTradesMovimientos();
    }

    public void onSniperSymbolChange() {
        try {
            Integer userId = (securityBean != null && securityBean.getSelectedUserId() != null)
                    ? securityBean.getSelectedUserId()
                    : (securityBean != null ? securityBean.getIdUsuario() : 1);
            String encSym = java.net.URLEncoder.encode(this.selectedSniperPair != null ? this.selectedSniperPair : "EUR/USD", "UTF-8");
            String url = backendUrl + "/api/v1/user-sniper/buscar?symbol=" + encSym
                    + (selectedAccountId != null ? "&idCuenta=" + selectedAccountId : "&idUsuario=" + userId);
            RestTemplate restTemplate = SHARED_REST_TEMPLATE;
            String resp = restTemplate.getForObject(url, String.class);
            if (resp != null && !resp.isEmpty()) {
                ObjectMapper mapper = SHARED_MAPPER;
                JsonNode node = mapper.readTree(resp);
                this.sniperExistsInDb = node.path("found").asBoolean(false);
                this.currentSniperId = node.has("id") ? node.path("id").asInt() : null;
                this.sniperTimeframe = node.path("Temporalidad").asText("15min");
                this.sniperDaysBack = node.path("periodo").asInt(180);
                this.sniperMinConfidence = node.path("minConfidence").asDouble(75.0);
                this.sniperMinRr = node.path("minRr").asDouble(1.2);
                this.sniperMaxRr = node.path("maxRr").asDouble(1.5);
                this.sniperOperar = node.path("operar").asBoolean(true);
                this.sniperAccionCierre = node.path("accionCierre").asText("Continua");
                this.sniperTipoCierre = node.path("tipoCierre").asText("Estructural");
                this.sniperUsarBreakEven = node.path("usarBreakEven").asBoolean(true);
                this.sniperUsarTSL = node.path("usarTSL").asBoolean(false);
                this.sniperFiltroHorario = node.path("filtroHorario").asBoolean(true);
                this.sniperHoraInicio = node.path("horaInicio").asText("08:00");
                this.sniperHoraFin = node.path("horaFin").asText("16:00");
                String rawSearchH2 = node.path("horaInicio2").asText("");
                this.sniperHoraInicio2 = "null".equalsIgnoreCase(rawSearchH2) ? "" : rawSearchH2;
                String rawSearchHf2 = node.path("horaFin2").asText("");
                this.sniperHoraFin2 = "null".equalsIgnoreCase(rawSearchHf2) ? "" : rawSearchHf2;
                this.sniperMultiplicadorRiesgo = node.path("multiplicadorRiesgo").asDouble(1.0);
                this.sniperHasActiveTradesInDb = node.path("hasOpenTrades").asBoolean(false);
            }
        } catch (Exception e) {
            log.warn("Error buscando par SNIPER: {}", e.getMessage());
        }
        analyzeSniperPair();
        loadSniperRealTradesMovimientos();
    }

    public void pollSniperLive() {
        if (!"SNIPER".equalsIgnoreCase(this.activeStrategy)) return;
        try {
            if (this.selectedSniperPair == null || this.selectedSniperPair.trim().isEmpty()) {
                this.selectedSniperPair = "EUR/USD";
            }
            Integer effAccId = this.selectedAccountId != null ? this.selectedAccountId
                    : (this.selectedUserSniper != null ? this.selectedUserSniper.getIdCuenta() : null);
            String encSym = java.net.URLEncoder.encode(this.selectedSniperPair, "UTF-8");
            String url = String.format(java.util.Locale.US,
                    "%s/api/v1/sniper/analysis/%s?timeframe=%s&days=%d&live_only=true%s%s",
                    backendUrl,
                    encSym,
                    this.sniperTimeframe != null ? this.sniperTimeframe : "15min",
                    this.sniperDaysBack != null ? this.sniperDaysBack : 180,
                    effAccId != null ? ("&idCuenta=" + effAccId) : "",
                    this.sniperMultiplicadorRiesgo != null ? ("&multiplicadorRiesgo=" + this.sniperMultiplicadorRiesgo) : ""
            );
            String resp = SHARED_REST_TEMPLATE.getForObject(url, String.class);
            if (resp != null && !resp.isEmpty()) {
                JsonNode root = SHARED_MAPPER.readTree(resp);
                JsonNode hist = root.path("history");
                if (hist.isArray()) {
                    this.sniperHistoryJson = SHARED_MAPPER.writeValueAsString(hist);
                }
                JsonNode actTradesNode = root.path("activeTrades");
                this.sniperActiveTradesJson = (actTradesNode.isArray() && actTradesNode.size() > 0)
                        ? SHARED_MAPPER.writeValueAsString(actTradesNode)
                        : "[]";
            }
        } catch (Exception e) {
            log.error("Error en pollSniperLive: {}", e.getMessage());
        }
    }

    public void analyzeSniperPair() {
        try {
            if (this.selectedSniperPair == null || this.selectedSniperPair.trim().isEmpty()) {
                this.selectedSniperPair = "EUR/USD";
            }
            Integer effAccId = this.selectedAccountId != null ? this.selectedAccountId
                    : (this.selectedUserSniper != null ? this.selectedUserSniper.getIdCuenta() : null);
            String encSym = java.net.URLEncoder.encode(this.selectedSniperPair, "UTF-8");
            StringBuilder urlSb = new StringBuilder(String.format(java.util.Locale.US,
                    "%s/api/v1/sniper/analysis/%s?timeframe=%s&days=%d%s%s",
                    backendUrl,
                    encSym,
                    this.sniperTimeframe != null ? this.sniperTimeframe : "15min",
                    this.sniperDaysBack != null ? this.sniperDaysBack : 180,
                    effAccId != null ? ("&idCuenta=" + effAccId) : "",
                    this.sniperMultiplicadorRiesgo != null ? ("&multiplicadorRiesgo=" + this.sniperMultiplicadorRiesgo) : ""
            ));
            if (this.sniperMinConfidence != null) {
                urlSb.append("&minConfidence=").append(String.format(java.util.Locale.US, "%.2f", this.sniperMinConfidence));
            }
            if (this.sniperMinRr != null) {
                urlSb.append("&minRr=").append(String.format(java.util.Locale.US, "%.2f", this.sniperMinRr));
            }
            if (this.sniperMaxRr != null) {
                urlSb.append("&maxRr=").append(String.format(java.util.Locale.US, "%.2f", this.sniperMaxRr));
            }
            urlSb.append("&usarBreakEven=").append(this.sniperUsarBreakEven);
            urlSb.append("&usarTSL=").append(this.sniperUsarTSL);
            urlSb.append("&filtroHorario=").append(this.sniperFiltroHorario);
            if (this.sniperHoraInicio != null && !this.sniperHoraInicio.trim().isEmpty()) {
                urlSb.append("&horaInicio=").append(java.net.URLEncoder.encode(this.sniperHoraInicio.trim(), "UTF-8"));
            }
            if (this.sniperHoraFin != null && !this.sniperHoraFin.trim().isEmpty()) {
                urlSb.append("&horaFin=").append(java.net.URLEncoder.encode(this.sniperHoraFin.trim(), "UTF-8"));
            }
            urlSb.append("&horaInicio2=").append(java.net.URLEncoder.encode(this.sniperHoraInicio2 != null ? this.sniperHoraInicio2.trim() : "", "UTF-8"));
            urlSb.append("&horaFin2=").append(java.net.URLEncoder.encode(this.sniperHoraFin2 != null ? this.sniperHoraFin2.trim() : "", "UTF-8"));
            String url = urlSb.toString();
            RestTemplate restTemplate = SHARED_REST_TEMPLATE;
            String resp = restTemplate.getForObject(url, String.class);
            if (resp != null && !resp.isEmpty()) {
                ObjectMapper mapper = SHARED_MAPPER;
                JsonNode root = mapper.readTree(resp);

                JsonNode hist = root.path("history");
                this.sniperHistoryJson = hist.isArray() ? mapper.writeValueAsString(hist) : "[]";

                JsonNode actTradesNode = root.path("activeTrades");
                this.sniperActiveTradesJson = (actTradesNode.isArray() && actTradesNode.size() > 0)
                        ? mapper.writeValueAsString(actTradesNode)
                        : "[]";

                this.sniperBtInitialCapital = root.path("initialCapital").asDouble(1000.0);
                this.sniperBtAllocationPct = root.path("allocationPct").asDouble(1.0);

                JsonNode bt = root.path("backtest");
                if (!bt.isMissingNode() && !bt.isNull()) {
                    this.sniperBtStartDate = bt.path("startDate").asText("-");
                    this.sniperBtEndDate = bt.path("endDate").asText("-");
                    this.sniperBtTotalBars = bt.path("totalBars").asInt(0);
                    this.sniperBtTotalDays = bt.path("totalDays").asInt(0);

                    JsonNode btHist = bt.path("history");
                    this.sniperBtHistoryJson = btHist.isArray() ? mapper.writeValueAsString(btHist) : "[]";

                    JsonNode btEq = bt.path("equityCurve");
                    this.sniperBtEquityCurveJson = btEq.isArray() ? mapper.writeValueAsString(btEq) : "[]";

                    JsonNode btTrades = bt.path("trades");
                    this.sniperBtTradesJson = btTrades.isArray() ? mapper.writeValueAsString(btTrades) : "[]";

                    List<SignalTradeDto> tList = new ArrayList<>();
                    if (btTrades.isArray()) {
                        for (JsonNode tn : btTrades) {
                            SignalTradeDto st = new SignalTradeDto();
                            st.setTradeNum(tn.path("tradeNum").asInt());
                            st.setSignalType(tn.path("signalType").asText("SNIPER ML"));
                            st.setDirection(tn.path("direction").asText(""));
                            st.setAllocatedCapital(tn.path("allocatedCapital").asDouble(0.0));
                            st.setEntryDate(tn.path("entryDate").asText("-"));
                            st.setExitDate(tn.path("exitDate").asText("-"));
                            st.setEntryPriceA(tn.path("entryPriceA").asDouble(tn.path("entryPrice").asDouble(0.0)));
                            st.setExitPriceA(tn.path("exitPriceA").asDouble(tn.path("exitPrice").asDouble(0.0)));
                            st.setDurationBars(tn.path("durationBars").asInt(0));
                            st.setReturnPct(tn.path("returnPct").asDouble(0.0));
                            st.setPnl(tn.path("pnl").asDouble(0.0));
                            st.setPnlA(tn.path("pnlA").asDouble(0.0));
                            st.setPipsA(tn.path("pipsA").asDouble(tn.path("pips").asDouble(0.0)));
                            st.setIsWin(tn.path("isWin").asBoolean(true));
                            st.setExitReason(tn.path("exitReason").asText(""));
                            st.setAccumCapital(tn.path("accumCapital").asDouble(this.sniperBtInitialCapital));
                            tList.add(st);
                        }
                    }
                    this.sniperBtTradesList = tList;

                    JsonNode mNode = bt.path("metrics");
                    SignalBacktestMetricsDto mDto = new SignalBacktestMetricsDto();
                    mDto.setTotalTrades(mNode.path("totalTrades").asInt(0));
                    mDto.setWinningTrades(mNode.path("winningTrades").asInt(0));
                    mDto.setLosingTrades(mNode.path("losingTrades").asInt(0));
                    mDto.setWinRate(mNode.path("winRate").asDouble(0.0));
                    mDto.setNetProfit(mNode.path("netProfit").asDouble(0.0));
                    mDto.setTotalReturnPct(mNode.path("totalReturnPct").asDouble(0.0));
                    mDto.setProfitFactor(mNode.path("profitFactor").asDouble(0.0));
                    mDto.setSharpeRatio(mNode.path("sharpeRatio").asDouble(0.0));
                    mDto.setMaxDrawdown(mNode.path("maxDrawdown").asDouble(0.0));
                    mDto.setFinalCapital(mNode.path("finalCapital").asDouble(this.sniperBtInitialCapital));
                    this.sniperBtMetrics = mDto;
                }
            }
        } catch (Exception e) {
            log.error("Error en analyzeSniperPair: {}", e.getMessage());
        }
    }

    public void optimizarSniperPair() {
        if (isReadOnly() || isSniperEditBlocked()) {
            if (isSniperEditBlocked() && !isReadOnly()) {
                javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                        new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_WARN,
                                "Modificación Bloqueada", "No se puede calibrar: Existe una posición activa en mercado para este par."));
            }
            return;
        }
        try {
            if (this.selectedSniperPair == null || this.selectedSniperPair.trim().isEmpty()) {
                this.selectedSniperPair = "EUR/USD";
            }
            Integer effAccId = this.selectedAccountId != null ? this.selectedAccountId
                    : (this.selectedUserSniper != null ? this.selectedUserSniper.getIdCuenta() : null);
            String encSym = java.net.URLEncoder.encode(this.selectedSniperPair, "UTF-8");
            String url = String.format(java.util.Locale.US,
                    "%s/api/v1/sniper/optimize/%s%s",
                    backendUrl,
                    encSym,
                    effAccId != null ? ("?idCuenta=" + effAccId) : ""
            );
            RestTemplate restTemplate = OPTIMIZER_REST_TEMPLATE;
            org.springframework.http.HttpHeaders headers = new org.springframework.http.HttpHeaders();
            headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);
            org.springframework.http.HttpEntity<String> entity = new org.springframework.http.HttpEntity<>("{}", headers);

            org.springframework.http.ResponseEntity<String> respEntity = restTemplate.postForEntity(url, entity, String.class);
            String resp = respEntity.getBody();

            if (resp != null && !resp.isEmpty()) {
                ObjectMapper mapper = SHARED_MAPPER;
                JsonNode root = mapper.readTree(resp);
                JsonNode opt = root.path("optimal");
                if (!opt.isMissingNode() && !opt.isNull()) {
                    if (opt.has("timeframe") && !opt.path("timeframe").asText().isEmpty()) {
                        this.sniperTimeframe = opt.path("timeframe").asText();
                    }
                    if (opt.has("minConfidence")) {
                        this.sniperMinConfidence = opt.path("minConfidence").asDouble(this.sniperMinConfidence != null ? this.sniperMinConfidence : 65.0);
                    }
                    if (opt.has("minRr")) {
                        this.sniperMinRr = opt.path("minRr").asDouble(this.sniperMinRr != null ? this.sniperMinRr : 1.5);
                    }
                    if (opt.has("maxRr")) {
                        this.sniperMaxRr = opt.path("maxRr").asDouble(this.sniperMaxRr != null ? this.sniperMaxRr : 2.5);
                    }
                    if (opt.has("usarBreakEven")) {
                        this.sniperUsarBreakEven = opt.path("usarBreakEven").asBoolean(true);
                    }
                    if (opt.has("usarTSL")) {
                        this.sniperUsarTSL = opt.path("usarTSL").asBoolean(false);
                    }
                    if (opt.has("optimalStartHour") && !opt.path("optimalStartHour").asText().isEmpty()) {
                        this.sniperHoraInicio = opt.path("optimalStartHour").asText();
                        this.sniperFiltroHorario = true;
                    }
                    if (opt.has("optimalEndHour") && !opt.path("optimalEndHour").asText().isEmpty()) {
                        this.sniperHoraFin = opt.path("optimalEndHour").asText();
                    }
                    String optH2 = (opt.has("optimalStartHour2") && !opt.path("optimalStartHour2").isNull()) ? opt.path("optimalStartHour2").asText("") : "";
                    this.sniperHoraInicio2 = ("null".equalsIgnoreCase(optH2) || !optH2.contains(":")) ? "" : optH2;
                    String optHf2 = (opt.has("optimalEndHour2") && !opt.path("optimalEndHour2").isNull()) ? opt.path("optimalEndHour2").asText("") : "";
                    this.sniperHoraFin2 = ("null".equalsIgnoreCase(optHf2) || !optHf2.contains(":")) ? "" : optHf2;

                    JsonNode m = opt.path("metrics");
                    double wr = m.path("winRate").asDouble(0.0);
                    double pf = m.path("profitFactor").asDouble(0.0);
                    double pnl = m.path("netProfit").asDouble(0.0);

                    loadUserSniperList();
                    analyzeSniperPair();

                    String horarioMsg = this.sniperHoraInicio + "-" + this.sniperHoraFin;
                    if (this.sniperHoraInicio2 != null && !this.sniperHoraInicio2.trim().isEmpty()) {
                        horarioMsg += " y " + this.sniperHoraInicio2 + "-" + this.sniperHoraFin2;
                    }

                    String msgDetail = String.format(java.util.Locale.US,
                            "TF: %s | Conf: %.0f%% | R:R: %.1f:1 | Horario: %s | WinRate: %.1f%% | PF: %.2f | PnL: $%.2f USD",
                            this.sniperTimeframe, this.sniperMinConfidence, this.sniperMinRr,
                            horarioMsg, wr, pf, pnl);

                    javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                            new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_INFO,
                                    "Auto-Calibración SNIPER Exitosa", msgDetail));
                    return;
                }
            }

            analyzeSniperPair();
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_WARN,
                            "Calibración Finalizada", "No se encontraron mejoras adicionales para " + this.selectedSniperPair));
        } catch (Exception e) {
            log.error("Error en optimizarSniperPair: {}", e.getMessage(), e);
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_ERROR,
                            "Error al Calibrar SNIPER", e.getMessage()));
        }
    }

    public void guardarSniper() {
        if (isReadOnly() || isSniperEditBlocked()) {
            if (isSniperEditBlocked() && !isReadOnly()) {
                javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                        new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_WARN,
                                "Modificación Bloqueada", "No se puede guardar: Existe una posición activa en mercado para este par."));
            }
            return;
        }
        try {
            Integer userId = (securityBean != null && securityBean.getSelectedUserId() != null)
                    ? securityBean.getSelectedUserId()
                    : (securityBean != null ? securityBean.getIdUsuario() : 1);
            Integer effAccId = this.selectedAccountId != null ? this.selectedAccountId
                    : (this.selectedUserSniper != null ? this.selectedUserSniper.getIdCuenta() : null);
            RestTemplate restTemplate = SHARED_REST_TEMPLATE;
            org.springframework.http.HttpHeaders headers = new org.springframework.http.HttpHeaders();
            headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);

            java.util.Map<String, Object> payload = new java.util.HashMap<>();
            if (this.currentSniperId != null) {
                payload.put("id", this.currentSniperId);
            } else if (this.selectedUserSniper != null && this.selectedUserSniper.getId() != null
                    && this.selectedSniperPair != null && this.selectedSniperPair.equalsIgnoreCase(this.selectedUserSniper.getNumerador())) {
                payload.put("id", this.selectedUserSniper.getId());
            }
            payload.put("idUsuario", userId != null ? userId : 1);
            payload.put("idCuenta", effAccId);
            payload.put("symbol", this.selectedSniperPair);
            payload.put("Temporalidad", this.sniperTimeframe != null ? this.sniperTimeframe : "15min");
            payload.put("periodo", this.sniperDaysBack != null ? this.sniperDaysBack : 180);
            payload.put("minConfidence", this.sniperMinConfidence != null ? this.sniperMinConfidence : 75.0);
            payload.put("minRr", this.sniperMinRr != null ? this.sniperMinRr : 1.2);
            payload.put("maxRr", this.sniperMaxRr != null ? this.sniperMaxRr : 1.5);
            payload.put("operar", this.sniperOperar);
            payload.put("accionCierre", this.sniperAccionCierre != null ? this.sniperAccionCierre : "Continua");
            payload.put("tipoCierre", this.sniperTipoCierre != null ? this.sniperTipoCierre : "Estructural");
            payload.put("usarBreakEven", this.sniperUsarBreakEven);
            payload.put("usarTSL", this.sniperUsarTSL);
            payload.put("filtroHorario", this.sniperFiltroHorario);
            payload.put("horaInicio", this.sniperHoraInicio != null ? this.sniperHoraInicio : "08:00");
            payload.put("horaFin", this.sniperHoraFin != null ? this.sniperHoraFin : "16:00");
            String h2Val = (this.sniperHoraInicio2 != null && !this.sniperHoraInicio2.trim().isEmpty() && !"null".equalsIgnoreCase(this.sniperHoraInicio2.trim()) && this.sniperHoraInicio2.contains(":")) ? this.sniperHoraInicio2.trim() : null;
            String hf2Val = (this.sniperHoraFin2 != null && !this.sniperHoraFin2.trim().isEmpty() && !"null".equalsIgnoreCase(this.sniperHoraFin2.trim()) && this.sniperHoraFin2.contains(":")) ? this.sniperHoraFin2.trim() : null;
            payload.put("horaInicio2", h2Val);
            payload.put("horaFin2", hf2Val);
            payload.put("multiplicadorRiesgo", this.sniperMultiplicadorRiesgo != null ? this.sniperMultiplicadorRiesgo : 1.0);

            org.springframework.http.HttpEntity<java.util.Map<String, Object>> entity = new org.springframework.http.HttpEntity<>(payload, headers);
            restTemplate.postForEntity(backendUrl + "/api/v1/user-sniper/guardar", entity, String.class);
            this.sniperExistsInDb = true;
            loadUserSniperList();
            analyzeSniperPair();
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_INFO,
                            "SNIPER Guardado", "Se guardó la configuración SNIPER para " + this.selectedSniperPair));
        } catch (Exception e) {
            log.error("Error guardando SNIPER: {}", e.getMessage());
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_ERROR,
                            "Error al Guardar SNIPER", e.getMessage()));
        }
    }

    public void borrarSniper() {
        if (isReadOnly() || isSniperEditBlocked()) {
            if (isSniperEditBlocked() && !isReadOnly()) {
                javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                        new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_WARN,
                                "Modificación Bloqueada", "No se puede borrar: Existe una posición activa en mercado para este par."));
            }
            return;
        }
        try {
            Integer userId = (securityBean != null && securityBean.getSelectedUserId() != null)
                    ? securityBean.getSelectedUserId()
                    : (securityBean != null ? securityBean.getIdUsuario() : 1);
            Integer effAccId = this.selectedAccountId != null ? this.selectedAccountId
                    : (this.selectedUserSniper != null ? this.selectedUserSniper.getIdCuenta() : null);
            RestTemplate restTemplate = SHARED_REST_TEMPLATE;
            org.springframework.http.HttpHeaders headers = new org.springframework.http.HttpHeaders();
            headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);

            java.util.Map<String, Object> payload = new java.util.HashMap<>();
            if (this.currentSniperId != null) {
                payload.put("id", this.currentSniperId);
            } else if (this.selectedUserSniper != null && this.selectedUserSniper.getId() != null
                    && this.selectedSniperPair != null && this.selectedSniperPair.equalsIgnoreCase(this.selectedUserSniper.getNumerador())) {
                payload.put("id", this.selectedUserSniper.getId());
            }
            payload.put("idUsuario", userId != null ? userId : 1);
            payload.put("idCuenta", effAccId);
            payload.put("symbol", this.selectedSniperPair);
            if (this.currentSniperId != null && this.currentSniperId > 0) {
                payload.put("id", this.currentSniperId);
            }

            org.springframework.http.HttpEntity<java.util.Map<String, Object>> entity = new org.springframework.http.HttpEntity<>(payload, headers);
            restTemplate.postForEntity(backendUrl + "/api/v1/user-sniper/borrar", entity, String.class);
            this.sniperExistsInDb = false;
            this.currentSniperId = null;
            this.sniperOperar = false;
            this.selectedUserSniper = null;
            loadUserSniperList();
            if (this.userSniperList != null && !this.userSniperList.isEmpty()) {
                onSelectUserSniper(this.userSniperList.get(0));
            } else {
                initSniperState();
            }
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_INFO,
                            "SNIPER Eliminado", "Se eliminó el par " + this.selectedSniperPair + " de SNIPER."));
        } catch (Exception e) {
            log.error("Error borrando SNIPER: {}", e.getMessage());
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_ERROR,
                            "Error al Borrar SNIPER", e.getMessage()));
        }
    }

    public void onSniperOperarToggle() {
        if (isReadOnly()) return;
        try {
            Integer userId = (securityBean != null && securityBean.getSelectedUserId() != null)
                    ? securityBean.getSelectedUserId()
                    : (securityBean != null ? securityBean.getIdUsuario() : 1);
            RestTemplate restTemplate = SHARED_REST_TEMPLATE;
            org.springframework.http.HttpHeaders headers = new org.springframework.http.HttpHeaders();
            headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);

            java.util.Map<String, Object> payload = new java.util.HashMap<>();
            if (this.currentSniperId != null) {
                payload.put("id", this.currentSniperId);
            } else if (this.selectedUserSniper != null && this.selectedUserSniper.getId() != null
                    && this.selectedSniperPair != null && this.selectedSniperPair.equalsIgnoreCase(this.selectedUserSniper.getNumerador())) {
                payload.put("id", this.selectedUserSniper.getId());
            }
            payload.put("idUsuario", userId != null ? userId : 1);
            payload.put("idCuenta", this.selectedAccountId);
            payload.put("symbol", this.selectedSniperPair);
            payload.put("operar", this.sniperOperar);

            org.springframework.http.HttpEntity<java.util.Map<String, Object>> entity = new org.springframework.http.HttpEntity<>(payload, headers);
            restTemplate.postForEntity(backendUrl + "/api/v1/user-sniper/update-operar", entity, String.class);
            loadUserSniperList();
            String estado = this.sniperOperar ? "ACTIVADA" : "DESACTIVADA";
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_INFO,
                            "Generar Órdenes SNIPER", "Generación de órdenes " + estado + " para " + this.selectedSniperPair));
        } catch (Exception e) {
            log.error("Error actualizando operar en SNIPER: {}", e.getMessage());
        }
    }

    public void loadSniperActiveCycles() {
        this.sniperActiveCycles = new ArrayList<>();
        if (this.selectedAccountId == null) return;
        loadAccountMarginHealth(this.selectedAccountId);
        try {
            RestTemplate restTemplate = SHARED_REST_TEMPLATE;
            String url = backendUrl + "/api/v1/trades/active-summary-sniper/" + this.selectedAccountId;
            String resp = restTemplate.getForObject(url, String.class);
            if (resp != null && !resp.isEmpty()) {
                ObjectMapper mapper = SHARED_MAPPER;
                JsonNode arr = mapper.readTree(resp);
                if (arr.isArray()) {
                    for (JsonNode n : arr) {
                        ActiveCycleSummaryDto dto = new ActiveCycleSummaryDto();
                        dto.setHasActiveCycle(true);
                        dto.setSetup(n.path("setup").asText(""));
                        dto.setPairA(n.path("pairA").asText(""));
                        dto.setPairB("");
                        dto.setTotalOpenTrades(n.path("totalOpenTrades").asInt(0));
                        dto.setTotalPnl(n.path("totalPnl").asDouble(0.0));
                        dto.setTotalMargin(n.path("totalMargin").asDouble(0.0));
                        dto.setReturnPct(n.path("returnPct").asDouble(0.0));
                        dto.setAvgEntryPriceA(n.path("avgEntryPriceA").asDouble(0.0));
                        dto.setCurrentPriceA(n.path("currentPriceA").asDouble(0.0));
                        dto.setSizeA(n.path("sizeA").asDouble(0.0));
                        dto.setMarginA(n.path("marginA").asDouble(0.0));
                        dto.setPnlA(n.path("pnlA").asDouble(0.0));
                        dto.setDirA(n.path("dirA").asText("LARGO"));
                        dto.setFirstEntryDate(n.path("firstEntryDate").asText(""));
                        dto.setLastEntryDate(n.path("lastEntryDate").asText(""));

                        List<ActiveTradeItemDto> tList = new ArrayList<>();
                        if (n.has("trades") && n.path("trades").isArray()) {
                            for (JsonNode trNode : n.path("trades")) {
                                ActiveTradeItemDto ti = new ActiveTradeItemDto();
                                ti.setIdTrade(trNode.path("idTrade").asInt(0));
                                ti.setSymbol(trNode.path("symbol").asText(""));
                                ti.setDirection(trNode.path("direction").asText(""));
                                ti.setSize(trNode.path("size").asDouble(0.0));
                                ti.setEntryPrice(trNode.path("entryPrice").asDouble(0.0));
                                ti.setCurrentPrice(trNode.path("currentPrice").asDouble(0.0));
                                ti.setMargin(trNode.path("margin").asDouble(0.0));
                                ti.setPnl(trNode.path("pnl").asDouble(0.0));
                                ti.setOpenTime(trNode.path("openTime").asText(""));
                                ti.setStatus(trNode.path("status").asText("OPEN"));
                                if (trNode.hasNonNull("takeProfit")) ti.setTakeProfit(trNode.path("takeProfit").asDouble());
                                if (trNode.hasNonNull("stopLoss")) ti.setStopLoss(trNode.path("stopLoss").asDouble());
                                ti.setBreakEven(trNode.path("isBreakEven").asBoolean(false));
                                ti.setHasBe(trNode.path("hasBe").asBoolean(false));
                                if (trNode.hasNonNull("bePrice")) ti.setBePrice(trNode.path("bePrice").asDouble());
                                ti.setHasTsl(trNode.path("hasTsl").asBoolean(false));
                                if (trNode.hasNonNull("tslPrice")) ti.setTslPrice(trNode.path("tslPrice").asDouble());
                                tList.add(ti);
                            }
                        }
                        dto.setTrades(tList);
                        this.sniperActiveCycles.add(dto);
                    }
                }
            }
            updateSniperActiveCycleSummaryForSelectedPair();
        } catch (Exception e) {
            log.warn("Error cargando posiciones activas SNIPER: {}", e.getMessage());
        }
    }

    public void closeSniperPosition(String symbol) {
        if (isReadOnly()) {
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_WARN,
                            "Modo Solo Lectura", "No puedes cerrar operaciones de otro usuario."));
            return;
        }
        try {
            Integer accId = this.selectedAccountId != null ? this.selectedAccountId : 2;
            RestTemplate restTemplate = OPTIMIZER_REST_TEMPLATE;
            org.springframework.http.HttpHeaders headers = new org.springframework.http.HttpHeaders();
            headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);
            java.util.Map<String, Object> payload = new java.util.HashMap<>();
            payload.put("symbol", symbol);
            payload.put("operar", 0);
            org.springframework.http.HttpEntity<java.util.Map<String, Object>> entity = new org.springframework.http.HttpEntity<>(payload, headers);
            String url = backendUrl + "/api/v1/trades/close-sniper/" + accId;
            restTemplate.postForEntity(url, entity, String.class);
            loadSniperActiveCycles();
            analyzeSniperPair();
            loadAccountMarginHealth(accId);
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_INFO,
                            "Cierre SNIPER", "Posición cerrada exitosamente para " + symbol));
        } catch (Exception e) {
            log.error("Error cerrando posición SNIPER para {}: {}", symbol, e.getMessage());
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_ERROR,
                            "Error al Cerrar SNIPER", e.getMessage()));
        }
    }

    // --- Sumatorias específicas de la Sección 3 para SNIPER ---
    public Double getSniperTotalActiveMargin() {
        double sum = 0.0;
        if (sniperActiveCycles != null) {
            for (ActiveCycleSummaryDto c : sniperActiveCycles) {
                sum += c.getTotalMargin();
            }
        }
        return sum;
    }

    public Double getSniperTotalActivePnl() {
        double sum = 0.0;
        if (sniperActiveCycles != null) {
            for (ActiveCycleSummaryDto c : sniperActiveCycles) {
                sum += c.getTotalPnl();
            }
        }
        return sum;
    }

    public String getFormattedSniperTotalActiveMargin() {
        return String.format(java.util.Locale.US, "%,.2f", getSniperTotalActiveMargin());
    }

    public String getFormattedSniperTotalActivePnl() {
        return String.format(java.util.Locale.US, "%,.2f", Math.abs(getSniperTotalActivePnl()));
    }

    public String getSniperTotalActivePnlSign() {
        return (getSniperTotalActivePnl() >= 0) ? "+" : "-";
    }

    public String getSniperTotalActivePnlColor() {
        return (getSniperTotalActivePnl() >= 0) ? "#15803d" : "#b91c1c";
    }

    private void updateSniperActiveCycleSummaryForSelectedPair() {
        this.sniperActiveCycleSummary = new ActiveCycleSummaryDto();
        if (this.sniperActiveCycles != null && this.selectedSniperPair != null) {
            String selClean = this.selectedSniperPair.replaceAll("[^A-Za-z0-9]", "").toUpperCase();
            for (ActiveCycleSummaryDto c : this.sniperActiveCycles) {
                String pairClean = c.getPairA() != null ? c.getPairA().replaceAll("[^A-Za-z0-9]", "").toUpperCase() : "";
                String setupClean = c.getSetup() != null ? c.getSetup().replaceAll("[^A-Za-z0-9]", "").toUpperCase() : "";
                if (selClean.equals(pairClean) || selClean.equals(setupClean)
                        || this.selectedSniperPair.equalsIgnoreCase(c.getPairA())
                        || this.selectedSniperPair.equalsIgnoreCase(c.getSetup())) {
                    this.sniperActiveCycleSummary = c;
                    break;
                }
            }
        }
    }

    public void cerrarPosicionSniper(String symbol) {
        if (isReadOnly()) return;
        try {
            if (symbol == null || symbol.trim().isEmpty()) {
                symbol = this.selectedSniperPair;
            }
            if (symbol == null || symbol.trim().isEmpty()) return;
            if (this.selectedAccountId == null) return;

            RestTemplate restTemplate = OPTIMIZER_REST_TEMPLATE;
            org.springframework.http.HttpHeaders headers = new org.springframework.http.HttpHeaders();
            headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);

            java.util.Map<String, Object> payload = new java.util.HashMap<>();
            payload.put("symbol", symbol);
            payload.put("operar", 0);

            org.springframework.http.HttpEntity<java.util.Map<String, Object>> entity = new org.springframework.http.HttpEntity<>(payload, headers);
            String url = backendUrl + "/api/v1/trades/close-sniper/" + this.selectedAccountId;
            restTemplate.postForEntity(url, entity, String.class);

            this.sniperOperar = false;
            loadSniperActiveCycles();
            loadUserSniperList();
            analyzeSniperPair();
            loadSniperRealTradesMovimientos();

            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_INFO,
                            "Cierre SNIPER", "Posición cerrada exitosamente para " + symbol));
        } catch (Exception e) {
            log.error("Error cerrando posición SNIPER para {}: {}", symbol, e.getMessage());
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_ERROR,
                            "Error Cierre", "No se pudo cerrar la posición SNIPER: " + e.getMessage()));
        }
    }

    public void loadSniperRealTradesMovimientos() {
        try {
            if (this.selectedSniperPair == null || this.selectedSniperPair.trim().isEmpty()) {
                this.selectedSniperPair = "EUR/USD";
            }
            if (this.sniperRealTradesStartDate == null) {
                this.sniperRealTradesStartDate = new java.util.Date(System.currentTimeMillis() - 7L * 24 * 3600 * 1000);
            }
            if (this.sniperRealTradesEndDate == null) {
                this.sniperRealTradesEndDate = new java.util.Date();
            }
            String encSym = java.net.URLEncoder.encode(this.selectedSniperPair, "UTF-8");
            String encStrat = java.net.URLEncoder.encode("SNIPER", "UTF-8");
            java.text.SimpleDateFormat sdf = new java.text.SimpleDateFormat("yyyy-MM-dd");
            String startParam = (this.sniperRealTradesStartDate != null) ? ("&startDate=" + sdf.format(this.sniperRealTradesStartDate)) : "";
            String endParam = (this.sniperRealTradesEndDate != null) ? ("&endDate=" + sdf.format(this.sniperRealTradesEndDate)) : "";
            String accParam = (this.selectedAccountId != null) ? ("&idCuenta=" + this.selectedAccountId) : "";

            String url = String.format("%s/api/v1/trades/movimientos/%s?pairB=%s&strategy=%s%s%s%s",
                    backendUrl, encSym, encSym, encStrat, accParam, startParam, endParam);
            RestTemplate restTemplate = SHARED_REST_TEMPLATE;
            String resp = restTemplate.getForObject(url, String.class);
            if (resp != null && !resp.isEmpty()) {
                ObjectMapper mapper = SHARED_MAPPER;
                JsonNode root = mapper.readTree(resp);
                JsonNode sNode = root.path("summary");
                RealTradesSummaryDto sum = new RealTradesSummaryDto();
                sum.setTotalTrades(sNode.path("totalTrades").asInt(0));
                sum.setOpenTrades(sNode.path("openTrades").asInt(0));
                sum.setClosedTrades(sNode.path("closedTrades").asInt(0));
                sum.setWinningTrades(sNode.path("winningTrades").asInt(0));
                sum.setLosingTrades(sNode.path("losingTrades").asInt(0));
                sum.setWinRate(sNode.path("winRate").asDouble(0.0));
                sum.setProfitFactor(sNode.path("profitFactor").asDouble(0.0));
                sum.setTotalPnl(sNode.path("totalPnl").asDouble(0.0));
                sum.setTotalCommission(sNode.path("totalCommission").asDouble(0.0));
                sum.setNetProfit(sNode.path("netProfit").asDouble(0.0));
                sum.setTotalReturnPct(sNode.path("totalReturnPct").asDouble(0.0));
                sum.setInitialCapital(sNode.path("initialCapital").asDouble(1000.0));
                sum.setCurrentCapital(sNode.path("currentCapital").asDouble(1000.0));
                sum.setTotalMarginUsed(sNode.path("totalMarginUsed").asDouble(0.0));
                sum.setAccountName(sNode.path("accountName").asText(""));
                sum.setTotalCycles(sNode.path("totalCycles").asInt(0));
                sum.setStartDate(sNode.path("startDate").asText("-"));
                sum.setEndDate(sNode.path("endDate").asText("-"));
                sum.setTotalDays(sNode.path("totalDays").asInt(0));
                sum.setAvgCycleHours(sNode.path("avgCycleHours").asDouble(0.0));
                sum.setAvgCycleDays(sNode.path("avgCycleDays").asDouble(0.0));
                sum.setRatioTimeframe(sNode.path("ratioTimeframe").asText(this.sniperTimeframe));
                sum.setRatioOperar(sNode.path("ratioOperar").asBoolean(this.sniperOperar));
                this.sniperRealTradesSummary = sum;

                JsonNode eqNode = root.path("equityCurve");
                this.sniperRealTradesEquityCurveJson = eqNode.isArray() ? mapper.writeValueAsString(eqNode) : "[]";

                List<RealTradeItemDto> items = new ArrayList<>();
                JsonNode tArr = root.path("trades");
                this.sniperRealTradesJson = (tArr != null && tArr.isArray()) ? mapper.writeValueAsString(tArr) : "[]";
                int realEntryCounter = 1;
                double totalRealSize = 0.0;
                double totalRealCommission = 0.0;
                double totalRealPnl = 0.0;
                double totalRealNetPnl = 0.0;

                if (tArr != null && tArr.isArray()) {
                    for (JsonNode tn : tArr) {
                        if (tn.path("isSubtotal").asBoolean(false)) {
                            continue;
                        }
                        RealTradeItemDto it = new RealTradeItemDto();
                        it.setIdTrade(tn.path("idTrade").asInt(0));
                        it.setTicketId(tn.path("ticketId").asText(""));
                        it.setSymbol(tn.path("symbol").asText(this.selectedSniperPair));
                        it.setDirection(tn.path("direction").asText("LARGO"));
                        it.setStatus(tn.path("status").asText("CLOSED"));
                        double sz = tn.path("size").asDouble(0.0);
                        it.setSize(sz);
                        totalRealSize += sz;
                        if (!tn.path("entryPrice").isNull()) it.setEntryPrice(tn.path("entryPrice").asDouble());
                        if (!tn.path("exitPrice").isNull()) it.setExitPrice(tn.path("exitPrice").asDouble());
                        it.setOpenTime(tn.path("openTime").asText(""));
                        it.setCloseTime(tn.path("closeTime").asText(""));
                        double comm = tn.path("commission").asDouble(0.0);
                        it.setCommission(comm);
                        totalRealCommission += comm;
                        double pnl = tn.path("pnl").asDouble(0.0);
                        it.setPnl(pnl);
                        totalRealPnl += pnl;
                        double netPnl = tn.path("netPnl").asDouble(0.0);
                        it.setNetPnl(netPnl);
                        totalRealNetPnl += netPnl;
                        it.setCycleNum(realEntryCounter);
                        it.setTradeNum(realEntryCounter++);
                        it.setIsSubtotal(false);
                        items.add(it);
                    }
                }

                if (!items.isEmpty()) {
                    RealTradeItemDto totalRow = new RealTradeItemDto();
                    totalRow.setIsSubtotal(true);
                    totalRow.setStrategy("TOTAL");
                    totalRow.setTicketId("TOTAL");
                    totalRow.setSymbol("TOTAL");
                    totalRow.setDirection("");
                    totalRow.setStatus("");
                    totalRow.setSize(totalRealSize);
                    totalRow.setTradeCount(items.size());
                    totalRow.setCommission(totalRealCommission);
                    totalRow.setPnl(totalRealPnl);
                    totalRow.setNetPnl(totalRealNetPnl);
                    totalRow.setCycleNum(0);
                    items.add(totalRow);
                }

                this.sniperRealTradesList = items;
            }
        } catch (Exception e) {
            log.warn("Error cargando movimientos reales de SNIPER: {}", e.getMessage());
        }
    }

    // =========================================================================
    // --- ENTRADA MANUAL POR CANTIDAD (MODAL RATIO - SECCIÓN 2) ---
    // =========================================================================
    private String entradaManualRatioSetup = "";
    private String entradaManualNumerador = "";
    private String entradaManualDenominador = "";
    private Integer entradaManualRatioId = null;
    private String entradaManualDireccion = "CORTO"; // Fijo: Par A (arriba) en Venta / Par B (abajo) en Compra
    private Double entradaManualCantidadA = 3000.0;
    private Double entradaManualCantidadB = 3000.0;
    private Double entradaManualEquivalentUnitsB = 3000.0;
    private boolean entradaManualAutoEquivalencia = true;

    private Double entradaManualPriceA = 0.0;
    private Double entradaManualPriceB = 0.0;
    private Double entradaManualNotionalA = 0.0;
    private Double entradaManualNotionalB = 0.0;
    private Double entradaManualNotionalDiffPct = 0.0;
    private boolean entradaManualEquallyBalanced = true;

    private Double entradaManualMargenA = 0.0;
    private Double entradaManualMargenB = 0.0;
    private Double entradaManualTotalMargin = 0.0;

    private Double entradaManualAccountCapital = 0.0;
    private Double entradaManualAccountEquity = 0.0;
    private Double entradaManualCurrentMargin = 0.0;
    private Double entradaManualCurrentIndicator = 0.0;
    private Double entradaManualProjectedMargin = 0.0;
    private Double entradaManualProjectedIndicator = 0.0;
    private Double entradaManualMinMarginRequired = 200.0;
    private boolean entradaManualAllowed = false;
    private boolean entradaManualCanOperate = true;
    private String entradaManualWarningMessage = null;

    public String getEntradaManualRatioSetup() { return entradaManualRatioSetup; }
    public void setEntradaManualRatioSetup(String entradaManualRatioSetup) { this.entradaManualRatioSetup = entradaManualRatioSetup; }
    public String getEntradaManualNumerador() { return entradaManualNumerador; }
    public void setEntradaManualNumerador(String entradaManualNumerador) { this.entradaManualNumerador = entradaManualNumerador; }
    public String getEntradaManualDenominador() { return entradaManualDenominador; }
    public void setEntradaManualDenominador(String entradaManualDenominador) { this.entradaManualDenominador = entradaManualDenominador; }
    public Integer getEntradaManualRatioId() { return entradaManualRatioId; }
    public void setEntradaManualRatioId(Integer entradaManualRatioId) { this.entradaManualRatioId = entradaManualRatioId; }
    public String getEntradaManualDireccion() { return entradaManualDireccion; }
    public void setEntradaManualDireccion(String entradaManualDireccion) { this.entradaManualDireccion = entradaManualDireccion; }
    public Double getEntradaManualCantidadA() { return entradaManualCantidadA; }
    public void setEntradaManualCantidadA(Double entradaManualCantidadA) { this.entradaManualCantidadA = entradaManualCantidadA; }
    public Double getEntradaManualCantidadB() { return entradaManualCantidadB; }
    public void setEntradaManualCantidadB(Double entradaManualCantidadB) { this.entradaManualCantidadB = entradaManualCantidadB; }
    public Double getEntradaManualEquivalentUnitsB() { return entradaManualEquivalentUnitsB; }
    public void setEntradaManualEquivalentUnitsB(Double entradaManualEquivalentUnitsB) { this.entradaManualEquivalentUnitsB = entradaManualEquivalentUnitsB; }
    public boolean isEntradaManualAutoEquivalencia() { return entradaManualAutoEquivalencia; }
    public void setEntradaManualAutoEquivalencia(boolean entradaManualAutoEquivalencia) { this.entradaManualAutoEquivalencia = entradaManualAutoEquivalencia; }
    public Double getEntradaManualPriceA() { return entradaManualPriceA; }
    public Double getEntradaManualPriceB() { return entradaManualPriceB; }
    public Double getEntradaManualNotionalA() { return entradaManualNotionalA; }
    public Double getEntradaManualNotionalB() { return entradaManualNotionalB; }
    public Double getEntradaManualNotionalDiffPct() { return entradaManualNotionalDiffPct; }
    public boolean isEntradaManualEquallyBalanced() { return entradaManualEquallyBalanced; }
    public Double getEntradaManualMargenA() { return entradaManualMargenA; }
    public Double getEntradaManualMargenB() { return entradaManualMargenB; }
    public Double getEntradaManualTotalMargin() { return entradaManualTotalMargin; }
    public Double getEntradaManualAccountCapital() { return entradaManualAccountCapital; }
    public Double getEntradaManualAccountEquity() { return entradaManualAccountEquity; }
    public Double getEntradaManualCurrentMargin() { return entradaManualCurrentMargin; }
    public Double getEntradaManualCurrentIndicator() { return entradaManualCurrentIndicator; }
    public Double getEntradaManualProjectedMargin() { return entradaManualProjectedMargin; }
    public Double getEntradaManualProjectedIndicator() { return entradaManualProjectedIndicator; }
    public Double getEntradaManualMinMarginRequired() { return entradaManualMinMarginRequired; }
    public boolean isEntradaManualAllowed() { return entradaManualAllowed; }
    public boolean isEntradaManualCanOperate() { return entradaManualCanOperate; }
    public String getEntradaManualWarningMessage() { return entradaManualWarningMessage; }

    public String getFormattedEntradaManualNotionalA() {
        return String.format(java.util.Locale.US, "$%,.2f USD", entradaManualNotionalA != null ? entradaManualNotionalA : 0.0);
    }
    public String getFormattedEntradaManualNotionalB() {
        return String.format(java.util.Locale.US, "$%,.2f USD", entradaManualNotionalB != null ? entradaManualNotionalB : 0.0);
    }
    public String getFormattedEntradaManualMargenA() {
        return String.format(java.util.Locale.US, "$%,.2f USD", entradaManualMargenA != null ? entradaManualMargenA : 0.0);
    }
    public String getFormattedEntradaManualMargenB() {
        return String.format(java.util.Locale.US, "$%,.2f USD", entradaManualMargenB != null ? entradaManualMargenB : 0.0);
    }
    public String getFormattedEntradaManualTotalMargin() {
        return String.format(java.util.Locale.US, "$%,.2f USD", entradaManualTotalMargin != null ? entradaManualTotalMargin : 0.0);
    }
    public String getFormattedEntradaManualCurrentIndicator() {
        return String.format(java.util.Locale.US, "%,.1f%%", entradaManualCurrentIndicator != null ? entradaManualCurrentIndicator : 0.0);
    }
    public String getFormattedEntradaManualProjectedIndicator() {
        return String.format(java.util.Locale.US, "%,.1f%%", entradaManualProjectedIndicator != null ? entradaManualProjectedIndicator : 0.0);
    }
    public String getFormattedEntradaManualMinMargin() {
        return String.format(java.util.Locale.US, "%,.0f%%", entradaManualMinMarginRequired != null ? entradaManualMinMarginRequired : 200.0);
    }
    public String getFormattedEntradaManualDiffPct() {
        return String.format(java.util.Locale.US, "%,.1f%%", entradaManualNotionalDiffPct != null ? entradaManualNotionalDiffPct : 0.0);
    }

    public String getEntradaManualDireccionA() {
        return "LARGO".equalsIgnoreCase(this.entradaManualDireccion) ? "COMPRA" : "VENTA";
    }

    public String getEntradaManualDireccionB() {
        return "LARGO".equalsIgnoreCase(this.entradaManualDireccion) ? "VENTA" : "COMPRA";
    }

    public boolean isEntradaManualLargo() {
        return "LARGO".equalsIgnoreCase(this.entradaManualDireccion);
    }

    public void abrirEntradaManualRatio() {
        this.entradaManualNumerador = this.selectedPair != null && !this.selectedPair.isEmpty() ? this.selectedPair : "EUR/USD";
        this.entradaManualDenominador = this.selectedPair2 != null && !this.selectedPair2.isEmpty() ? this.selectedPair2 : "USD/CAD";
        if (this.selectedUserRatio != null && this.selectedUserRatio.getNumerador() != null && this.selectedUserRatio.getDenominador() != null) {
            this.entradaManualRatioSetup = this.selectedUserRatio.getNumerador() + " - " + this.selectedUserRatio.getDenominador();
            this.entradaManualRatioId = this.selectedUserRatio.getId();
        } else {
            this.entradaManualRatioSetup = this.entradaManualNumerador + " - " + this.entradaManualDenominador;
            this.entradaManualRatioId = null;
        }
        this.entradaManualDireccion = "AUTO"; // Se autodetecta desde precios normalizados
        this.entradaManualCantidadA = 3000.0;
        this.entradaManualAutoEquivalencia = true;
        actualizarPreviewEntradaManual();
    }

    public void onEntradaManualCantidadAChange() {
        this.entradaManualAutoEquivalencia = true;
        actualizarPreviewEntradaManual();
    }

    public void onEntradaManualCantidadBChange() {
        this.entradaManualAutoEquivalencia = true;
        actualizarPreviewEntradaManual();
    }

    public void onEntradaManualDireccionChange() {
        actualizarPreviewEntradaManual();
    }

    public void toggleEntradaManualDireccion() {
        if ("LARGO".equalsIgnoreCase(this.entradaManualDireccion)) {
            this.entradaManualDireccion = "CORTO";
        } else {
            this.entradaManualDireccion = "LARGO";
        }
        actualizarPreviewEntradaManual();
    }

    public void onEntradaManualAutoEquivalenciaToggle() {
        this.entradaManualAutoEquivalencia = true;
        actualizarPreviewEntradaManual();
    }

    public void aplicarEquivalenciaAutomatica() {
        this.entradaManualAutoEquivalencia = true;
        actualizarPreviewEntradaManual();
    }

    public void actualizarPreviewEntradaManual() {
        this.entradaManualAutoEquivalencia = true;
        Integer accId = selectedAccountId;
        if (accId == null || accId == 0) {
            accId = 2;
        }
        try {
            RestTemplate restTemplate = SHARED_REST_TEMPLATE;
            org.springframework.http.HttpHeaders headers = new org.springframework.http.HttpHeaders();
            headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);

            java.util.Map<String, Object> payload = new java.util.HashMap<>();
            payload.put("idCuenta", accId);
            payload.put("numerador", this.entradaManualNumerador);
            payload.put("denominador", this.entradaManualDenominador);
            payload.put("directionRatio", this.entradaManualDireccion != null ? this.entradaManualDireccion : "AUTO");
            payload.put("unitsA", this.entradaManualCantidadA != null && this.entradaManualCantidadA > 0 ? this.entradaManualCantidadA : 1000.0);
            payload.put("autoEquivalence", true);

            String url = backendUrl + "/api/v1/trades/preview-manual-ratio";
            org.springframework.http.HttpEntity<java.util.Map<String, Object>> requestEntity = new org.springframework.http.HttpEntity<>(payload, headers);
            org.springframework.http.ResponseEntity<String> response = restTemplate.postForEntity(url, requestEntity, String.class);

            if (response.getStatusCode().is2xxSuccessful() && response.getBody() != null) {
                ObjectMapper mapper = SHARED_MAPPER;
                JsonNode root = mapper.readTree(response.getBody());

                this.entradaManualDireccion = root.path("directionRatio").asText("CORTO");
                this.entradaManualPriceA = root.path("priceA").asDouble(0.0);
                this.entradaManualPriceB = root.path("priceB").asDouble(0.0);
                this.entradaManualEquivalentUnitsB = root.path("equivalentUnitsB").asDouble(3000.0);
                if (this.entradaManualAutoEquivalencia || this.entradaManualCantidadB == null || this.entradaManualCantidadB <= 0) {
                    this.entradaManualCantidadB = this.entradaManualEquivalentUnitsB;
                }
                this.entradaManualNotionalA = root.path("notionalA").asDouble(0.0);
                this.entradaManualNotionalB = root.path("notionalB").asDouble(0.0);
                this.entradaManualNotionalDiffPct = root.path("notionalDiffPct").asDouble(0.0);
                this.entradaManualEquallyBalanced = root.path("isEquallyBalanced").asBoolean(true);

                this.entradaManualMargenA = root.path("margenA").asDouble(0.0);
                this.entradaManualMargenB = root.path("margenB").asDouble(0.0);
                this.entradaManualTotalMargin = root.path("totalPlannedMargin").asDouble(0.0);

                this.entradaManualAccountCapital = root.path("accountCapital").asDouble(0.0);
                this.entradaManualAccountEquity = root.path("accountEquity").asDouble(0.0);
                this.entradaManualCurrentMargin = root.path("currentMargin").asDouble(0.0);
                this.entradaManualCurrentIndicator = root.path("currentMarginIndicator").asDouble(0.0);
                this.entradaManualProjectedMargin = root.path("projectedMargin").asDouble(0.0);
                this.entradaManualProjectedIndicator = root.path("projectedMarginIndicator").asDouble(0.0);
                this.entradaManualMinMarginRequired = root.path("minMarginRequired").asDouble(200.0);
                this.entradaManualCanOperate = root.path("canOperate").asBoolean(true);
                this.entradaManualAllowed = root.path("isAllowed").asBoolean(false);
                this.entradaManualWarningMessage = root.hasNonNull("warningMessage") ? root.path("warningMessage").asText() : null;
            }
        } catch (Exception ex) {
            log.error("Error al actualizar preview de entrada manual: {}", ex.getMessage(), ex);
            this.entradaManualAllowed = false;
            this.entradaManualWarningMessage = "Error al calcular margen: " + ex.getMessage();
        }
    }

    public void ejecutarEntradaManualRatio() {
        if (!this.entradaManualAllowed) {
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(
                            javax.faces.application.FacesMessage.SEVERITY_ERROR,
                            "Orden Bloqueada",
                            this.entradaManualWarningMessage != null ? this.entradaManualWarningMessage : "La orden rebasa el Indicador de Margen Mínimo permitido."));
            return;
        }

        Integer accId = selectedAccountId;
        if (accId == null || accId == 0) {
            accId = 2;
        }

        try {
            RestTemplate restTemplate = SHARED_REST_TEMPLATE;
            org.springframework.http.HttpHeaders headers = new org.springframework.http.HttpHeaders();
            headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);

            java.util.Map<String, Object> payload = new java.util.HashMap<>();
            payload.put("idCuenta", accId);
            payload.put("numerador", this.entradaManualNumerador);
            payload.put("denominador", this.entradaManualDenominador);
            payload.put("directionRatio", this.entradaManualDireccion);
            payload.put("unitsA", this.entradaManualCantidadA);
            payload.put("unitsB", this.entradaManualCantidadB);
            payload.put("setup", this.entradaManualRatioSetup);

            String url = backendUrl + "/api/v1/trades/open-manual-ratio";
            org.springframework.http.HttpEntity<java.util.Map<String, Object>> requestEntity = new org.springframework.http.HttpEntity<>(payload, headers);
            org.springframework.http.ResponseEntity<String> response = restTemplate.postForEntity(url, requestEntity, String.class);

            if (response.getStatusCode().is2xxSuccessful()) {
                javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                        new javax.faces.application.FacesMessage(
                                javax.faces.application.FacesMessage.SEVERITY_INFO,
                                "Entrada Ejecutada con Éxito",
                                "Se han enviado y confirmado las órdenes de " + this.entradaManualRatioSetup + " en FOREX.com."));

                org.primefaces.PrimeFaces.current().executeScript("PF('entradaManualRatioDlg').hide();");
                loadUserRatiosList();
                loadAllActiveCycles();
                analyzePair();
            } else {
                javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                        new javax.faces.application.FacesMessage(
                                javax.faces.application.FacesMessage.SEVERITY_ERROR,
                                "Error al Ejecutar Orden",
                                "El servidor devolvió estado " + response.getStatusCodeValue()));
            }
        } catch (org.springframework.web.client.HttpStatusCodeException httpEx) {
            log.error("Error HTTP al ejecutar entrada manual: {}", httpEx.getResponseBodyAsString());
            String errDetail = httpEx.getResponseBodyAsString();
            try {
                ObjectMapper mapper = SHARED_MAPPER;
                JsonNode errNode = mapper.readTree(errDetail);
                if (errNode.has("detail")) {
                    errDetail = errNode.path("detail").asText();
                }
            } catch (Exception eJson) {}
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(
                            javax.faces.application.FacesMessage.SEVERITY_ERROR,
                            "Orden Rechazada",
                            errDetail));
        } catch (Exception ex) {
            log.error("Excepción al ejecutar entrada manual: {}", ex.getMessage(), ex);
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(
                            javax.faces.application.FacesMessage.SEVERITY_ERROR,
                            "Error del Sistema",
                            ex.getMessage()));
        }
    }

    // =========================================================================
    // --- ENTRADA POR COBERTURA (MODAL RATIO — 1 PATA EN CONTRA) ---
    // =========================================================================
    private String coberturaRatioSetup = "";
    private String coberturaRatioNumerador = "";
    private String coberturaRatioDenominador = "";
    private Integer coberturaRatioId = null;
    private String coberturaSelectedSymbol = "";
    private List<String> coberturaPairOptions = new ArrayList<>();
    private String coberturaMainDirection = "LARGO";
    private String coberturaDirection = "CORTO";
    private Double coberturaSuggestedUnits = 0.0;
    private Double coberturaUnits = null;
    private Double coberturaPrice = 0.0;
    private Double coberturaNotional = 0.0;
    private Double coberturaMarginUsed = 0.0;
    private Double coberturaAccountEquity = 0.0;
    private Double coberturaAvailableEquity = 0.0;
    private Double coberturaCurrentMargin = 0.0;
    private Double coberturaCurrentIndicator = 0.0;
    private Double coberturaProjectedMargin = 0.0;
    private Double coberturaProjectedIndicator = 0.0;
    private Double coberturaMinMarginRequired = 200.0;
    private boolean coberturaAllowed = false;
    private String coberturaWarningMessage = null;

    public String getCoberturaRatioSetup() { return coberturaRatioSetup; }
    public String getCoberturaRatioNumerador() { return coberturaRatioNumerador; }
    public String getCoberturaRatioDenominador() { return coberturaRatioDenominador; }
    public Integer getCoberturaRatioId() { return coberturaRatioId; }
    public String getCoberturaSelectedSymbol() { return coberturaSelectedSymbol; }
    public void setCoberturaSelectedSymbol(String coberturaSelectedSymbol) { this.coberturaSelectedSymbol = coberturaSelectedSymbol; }
    public List<String> getCoberturaPairOptions() { return coberturaPairOptions; }
    public String getCoberturaMainDirection() { return coberturaMainDirection; }
    public String getCoberturaDirection() { return coberturaDirection; }
    public Double getCoberturaSuggestedUnits() { return coberturaSuggestedUnits != null ? coberturaSuggestedUnits : 0.0; }
    public Double getCoberturaUnits() { return coberturaUnits; }
    public void setCoberturaUnits(Double coberturaUnits) { this.coberturaUnits = coberturaUnits; }
    public Double getCoberturaPrice() { return coberturaPrice != null ? coberturaPrice : 0.0; }
    public Double getCoberturaNotional() { return coberturaNotional != null ? coberturaNotional : 0.0; }
    public Double getCoberturaMarginUsed() { return coberturaMarginUsed != null ? coberturaMarginUsed : 0.0; }
    public Double getCoberturaAccountEquity() { return coberturaAccountEquity != null ? coberturaAccountEquity : 0.0; }
    public Double getCoberturaAvailableEquity() { return coberturaAvailableEquity != null ? coberturaAvailableEquity : 0.0; }
    public Double getCoberturaCurrentMargin() { return coberturaCurrentMargin != null ? coberturaCurrentMargin : 0.0; }
    public Double getCoberturaCurrentIndicator() { return coberturaCurrentIndicator != null ? coberturaCurrentIndicator : 0.0; }
    public Double getCoberturaProjectedMargin() { return coberturaProjectedMargin != null ? coberturaProjectedMargin : 0.0; }
    public Double getCoberturaProjectedIndicator() { return coberturaProjectedIndicator != null ? coberturaProjectedIndicator : 0.0; }
    public Double getCoberturaMinMarginRequired() { return coberturaMinMarginRequired != null ? coberturaMinMarginRequired : 200.0; }
    public boolean isCoberturaAllowed() { return coberturaAllowed; }
    public String getCoberturaWarningMessage() { return coberturaWarningMessage; }
    public boolean isCoberturaLargo() { return "LARGO".equalsIgnoreCase(coberturaDirection); }

    public String getFormattedCoberturaSuggestedUnits() { return String.format(java.util.Locale.US, "%,.0f", getCoberturaSuggestedUnits()); }
    public String getFormattedCoberturaNotional() { return String.format(java.util.Locale.US, "$%,.2f", getCoberturaNotional()); }
    public String getFormattedCoberturaMarginUsed() { return String.format(java.util.Locale.US, "$%,.2f", getCoberturaMarginUsed()); }
    public String getFormattedCoberturaAccountEquity() { return String.format(java.util.Locale.US, "$%,.2f", getCoberturaAccountEquity()); }
    public String getFormattedCoberturaCurrentMargin() { return String.format(java.util.Locale.US, "$%,.2f", getCoberturaCurrentMargin()); }
    public String getFormattedCoberturaProjectedMargin() { return String.format(java.util.Locale.US, "$%,.2f", getCoberturaProjectedMargin()); }
    public String getFormattedCoberturaCurrentIndicator() {
        double v = getCoberturaCurrentIndicator();
        return v >= 9999.0 ? "∞" : String.format(java.util.Locale.US, "%,.1f%%", v);
    }
    public String getFormattedCoberturaProjectedIndicator() {
        double v = getCoberturaProjectedIndicator();
        return v >= 9999.0 ? "∞" : String.format(java.util.Locale.US, "%,.1f%%", v);
    }

    public void abrirEntradaCoberturaRatio() {
        ActiveCycleSummaryDto acs = getActiveCycleSummary();
        String num = (acs != null && acs.isHasActiveCycle() && acs.getPairA() != null && !acs.getPairA().isEmpty())
                ? acs.getPairA() : this.selectedPair;
        String den = (acs != null && acs.isHasActiveCycle() && acs.getPairB() != null && !acs.getPairB().isEmpty())
                ? acs.getPairB() : this.selectedPair2;
        this.coberturaRatioNumerador = num != null ? num : "";
        this.coberturaRatioDenominador = den != null ? den : "";
        this.coberturaRatioSetup = this.coberturaRatioNumerador + " - " + this.coberturaRatioDenominador;
        this.coberturaRatioId = this.currentRatioId;
        this.coberturaPairOptions = new ArrayList<>();
        if (!this.coberturaRatioNumerador.isEmpty()) this.coberturaPairOptions.add(this.coberturaRatioNumerador);
        if (!this.coberturaRatioDenominador.isEmpty() && !this.coberturaRatioDenominador.equals(this.coberturaRatioNumerador)) {
            this.coberturaPairOptions.add(this.coberturaRatioDenominador);
        }
        this.coberturaSelectedSymbol = !this.coberturaPairOptions.isEmpty() ? this.coberturaPairOptions.get(0) : "";
        this.coberturaUnits = null;
        previewEntradaCoberturaRatio();
    }

    public void onCoberturaPairChange() {
        this.coberturaUnits = null;
        previewEntradaCoberturaRatio();
    }

    public void onCoberturaUnitsChange() {
        previewEntradaCoberturaRatio();
    }

    public void previewEntradaCoberturaRatio() {
        try {
            Integer accId = this.selectedAccountId != null ? this.selectedAccountId : 2;
            RestTemplate restTemplate = SHARED_REST_TEMPLATE;
            org.springframework.http.HttpHeaders headers = new org.springframework.http.HttpHeaders();
            headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);

            java.util.Map<String, Object> payload = new java.util.HashMap<>();
            payload.put("idCuenta", accId);
            payload.put("numerador", this.coberturaRatioNumerador);
            payload.put("denominador", this.coberturaRatioDenominador);
            payload.put("symbol", this.coberturaSelectedSymbol);
            if (this.coberturaUnits != null && this.coberturaUnits > 0) {
                payload.put("units", this.coberturaUnits);
            }

            String url = backendUrl + "/api/v1/trades/preview-manual-coverage";
            org.springframework.http.HttpEntity<java.util.Map<String, Object>> reqEntity = new org.springframework.http.HttpEntity<>(payload, headers);
            org.springframework.http.ResponseEntity<String> resp = restTemplate.postForEntity(url, reqEntity, String.class);

            if (resp.getStatusCode().is2xxSuccessful() && resp.getBody() != null) {
                JsonNode root = SHARED_MAPPER.readTree(resp.getBody());
                this.coberturaMainDirection = root.path("mainDirection").asText("LARGO");
                this.coberturaDirection = root.path("coverageDirection").asText("CORTO");
                this.coberturaSuggestedUnits = root.path("suggestedUnits").asDouble(0.0);
                if (this.coberturaUnits == null || this.coberturaUnits <= 0) {
                    this.coberturaUnits = root.path("effectiveUnits").asDouble(this.coberturaSuggestedUnits);
                }
                this.coberturaPrice = root.path("price").asDouble(0.0);
                this.coberturaNotional = root.path("notional").asDouble(0.0);
                this.coberturaMarginUsed = root.path("marginUsed").asDouble(0.0);
                this.coberturaAccountEquity = root.path("accountEquity").asDouble(0.0);
                this.coberturaAvailableEquity = root.path("availableEquity").asDouble(0.0);
                this.coberturaCurrentMargin = root.path("currentMargin").asDouble(0.0);
                this.coberturaCurrentIndicator = root.path("currentMarginIndicator").asDouble(0.0);
                this.coberturaProjectedMargin = root.path("projectedMargin").asDouble(0.0);
                this.coberturaProjectedIndicator = root.path("projectedMarginIndicator").asDouble(0.0);
                this.coberturaMinMarginRequired = root.path("minMarginRequired").asDouble(200.0);
                this.coberturaAllowed = root.path("isAllowed").asBoolean(false);
                this.coberturaWarningMessage = root.hasNonNull("warningMessage") ? root.path("warningMessage").asText() : null;
            }
        } catch (Exception ex) {
            log.error("Error en previewEntradaCoberturaRatio: {}", ex.getMessage(), ex);
            this.coberturaAllowed = false;
            this.coberturaWarningMessage = "Error al evaluar margen de cobertura: " + ex.getMessage();
        }
    }

    public void ejecutarEntradaCoberturaRatio() {
        if (isReadOnly()) {
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_WARN,
                            "Modo Solo Lectura", "No tienes permiso para ejecutar coberturas."));
            return;
        }
        previewEntradaCoberturaRatio();
        if (!this.coberturaAllowed) {
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_ERROR,
                            "Cobertura Bloqueada",
                            this.coberturaWarningMessage != null ? this.coberturaWarningMessage : "La cobertura sobrepasa el Indicador de Margen permitido."));
            return;
        }
        try {
            Integer accId = this.selectedAccountId != null ? this.selectedAccountId : 2;
            RestTemplate restTemplate = SHARED_REST_TEMPLATE;
            org.springframework.http.HttpHeaders headers = new org.springframework.http.HttpHeaders();
            headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);

            java.util.Map<String, Object> payload = new java.util.HashMap<>();
            payload.put("idCuenta", accId);
            payload.put("numerador", this.coberturaRatioNumerador);
            payload.put("denominador", this.coberturaRatioDenominador);
            payload.put("symbol", this.coberturaSelectedSymbol);
            payload.put("units", this.coberturaUnits);
            payload.put("timeframe", this.timeframe != null ? this.timeframe : "1h");

            String url = backendUrl + "/api/v1/trades/open-manual-coverage";
            org.springframework.http.HttpEntity<java.util.Map<String, Object>> reqEntity = new org.springframework.http.HttpEntity<>(payload, headers);
            org.springframework.http.ResponseEntity<String> resp = restTemplate.postForEntity(url, reqEntity, String.class);

            if (resp.getStatusCode().is2xxSuccessful()) {
                javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                        new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_INFO,
                                "Cobertura Ejecutada",
                                "Se abrió la cobertura " + this.coberturaDirection + " de " + this.coberturaSelectedSymbol
                                        + " (" + String.format(java.util.Locale.US, "%,.0f", this.coberturaUnits) + " uds)."));
                org.primefaces.PrimeFaces.current().executeScript("PF('entradaCoberturaRatioDlg').hide();");
                loadUserRatiosList();
                loadAllActiveCycles();
                fetchUserRatioDetails();
                analyzePair();
            }
        } catch (org.springframework.web.client.HttpStatusCodeException httpEx) {
            String errDetail = httpEx.getResponseBodyAsString();
            try {
                JsonNode errNode = SHARED_MAPPER.readTree(errDetail);
                if (errNode.has("detail")) errDetail = errNode.path("detail").asText();
            } catch (Exception ignore) {}
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_ERROR,
                            "Cobertura Rechazada", errDetail));
        } catch (Exception ex) {
            log.error("Excepción al ejecutar cobertura manual: {}", ex.getMessage(), ex);
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_ERROR,
                            "Error del Sistema", ex.getMessage()));
        }
    }

    // =========================================================================
    // --- ENTRADA MANUAL POR RIESGO (MODAL RIDER / CART) ---
    // =========================================================================
    private String entradaManualRiderSymbol = "";
    private String entradaManualRiderDirection = "LARGO"; // "LARGO" / "CORTO"
    private Double entradaManualRiderUnits = null;
    private Double entradaManualRiderRecommendedUnits = null;
    private Double entradaManualRiderPrice = 0.0;
    private Double entradaManualRiderRiesgoPct = 1.0;
    private Double entradaManualRiderEntryBudget = 0.0;
    private Double entradaManualRiderNotional = 0.0;
    private Double entradaManualRiderMargin = 0.0;

    private Double entradaManualRiderAccountCapital = 0.0;
    private Double entradaManualRiderAccountEquity = 0.0;
    private Double entradaManualRiderAvailableEquity = 0.0;
    private Double entradaManualRiderCurrentMargin = 0.0;
    private Double entradaManualRiderCurrentIndicator = 0.0;
    private Double entradaManualRiderProjectedMargin = 0.0;
    private Double entradaManualRiderProjectedIndicator = 0.0;
    private Double entradaManualRiderMinMarginRequired = 200.0;
    private boolean entradaManualRiderAllowed = false;
    private boolean entradaManualRiderCanOperate = true;
    private String entradaManualRiderWarningMessage = null;

    public String getEntradaManualRiderSymbol() { return entradaManualRiderSymbol; }
    public void setEntradaManualRiderSymbol(String entradaManualRiderSymbol) { this.entradaManualRiderSymbol = entradaManualRiderSymbol; }

    public String getEntradaManualRiderDirection() { return entradaManualRiderDirection; }
    public void setEntradaManualRiderDirection(String entradaManualRiderDirection) { this.entradaManualRiderDirection = entradaManualRiderDirection; }

    public Double getEntradaManualRiderUnits() { return entradaManualRiderUnits; }
    public void setEntradaManualRiderUnits(Double entradaManualRiderUnits) { this.entradaManualRiderUnits = entradaManualRiderUnits; }

    public Double getEntradaManualRiderRecommendedUnits() { return entradaManualRiderRecommendedUnits; }
    public void setEntradaManualRiderRecommendedUnits(Double entradaManualRiderRecommendedUnits) { this.entradaManualRiderRecommendedUnits = entradaManualRiderRecommendedUnits; }

    public Double getEntradaManualRiderPrice() { return entradaManualRiderPrice; }
    public void setEntradaManualRiderPrice(Double entradaManualRiderPrice) { this.entradaManualRiderPrice = entradaManualRiderPrice; }

    public Double getEntradaManualRiderRiesgoPct() { return entradaManualRiderRiesgoPct; }
    public void setEntradaManualRiderRiesgoPct(Double entradaManualRiderRiesgoPct) { this.entradaManualRiderRiesgoPct = entradaManualRiderRiesgoPct; }

    public Double getEntradaManualRiderEntryBudget() { return entradaManualRiderEntryBudget; }
    public void setEntradaManualRiderEntryBudget(Double entradaManualRiderEntryBudget) { this.entradaManualRiderEntryBudget = entradaManualRiderEntryBudget; }

    public Double getEntradaManualRiderNotional() { return entradaManualRiderNotional; }
    public void setEntradaManualRiderNotional(Double entradaManualRiderNotional) { this.entradaManualRiderNotional = entradaManualRiderNotional; }

    public Double getEntradaManualRiderMargin() { return entradaManualRiderMargin; }
    public void setEntradaManualRiderMargin(Double entradaManualRiderMargin) { this.entradaManualRiderMargin = entradaManualRiderMargin; }

    public Double getEntradaManualRiderAccountCapital() { return entradaManualRiderAccountCapital; }
    public void setEntradaManualRiderAccountCapital(Double entradaManualRiderAccountCapital) { this.entradaManualRiderAccountCapital = entradaManualRiderAccountCapital; }

    public Double getEntradaManualRiderAccountEquity() { return entradaManualRiderAccountEquity; }
    public void setEntradaManualRiderAccountEquity(Double entradaManualRiderAccountEquity) { this.entradaManualRiderAccountEquity = entradaManualRiderAccountEquity; }

    public Double getEntradaManualRiderAvailableEquity() { return entradaManualRiderAvailableEquity; }
    public void setEntradaManualRiderAvailableEquity(Double entradaManualRiderAvailableEquity) { this.entradaManualRiderAvailableEquity = entradaManualRiderAvailableEquity; }

    public Double getEntradaManualRiderCurrentMargin() { return entradaManualRiderCurrentMargin; }
    public void setEntradaManualRiderCurrentMargin(Double entradaManualRiderCurrentMargin) { this.entradaManualRiderCurrentMargin = entradaManualRiderCurrentMargin; }

    public Double getEntradaManualRiderCurrentIndicator() { return entradaManualRiderCurrentIndicator; }
    public void setEntradaManualRiderCurrentIndicator(Double entradaManualRiderCurrentIndicator) { this.entradaManualRiderCurrentIndicator = entradaManualRiderCurrentIndicator; }

    public Double getEntradaManualRiderProjectedMargin() { return entradaManualRiderProjectedMargin; }
    public void setEntradaManualRiderProjectedMargin(Double entradaManualRiderProjectedMargin) { this.entradaManualRiderProjectedMargin = entradaManualRiderProjectedMargin; }

    public Double getEntradaManualRiderProjectedIndicator() { return entradaManualRiderProjectedIndicator; }
    public void setEntradaManualRiderProjectedIndicator(Double entradaManualRiderProjectedIndicator) { this.entradaManualRiderProjectedIndicator = entradaManualRiderProjectedIndicator; }

    public Double getEntradaManualRiderMinMarginRequired() { return entradaManualRiderMinMarginRequired; }
    public void setEntradaManualRiderMinMarginRequired(Double entradaManualRiderMinMarginRequired) { this.entradaManualRiderMinMarginRequired = entradaManualRiderMinMarginRequired; }

    public boolean isEntradaManualRiderAllowed() { return entradaManualRiderAllowed; }
    public void setEntradaManualRiderAllowed(boolean entradaManualRiderAllowed) { this.entradaManualRiderAllowed = entradaManualRiderAllowed; }

    public boolean isEntradaManualRiderCanOperate() { return entradaManualRiderCanOperate; }
    public void setEntradaManualRiderCanOperate(boolean entradaManualRiderCanOperate) { this.entradaManualRiderCanOperate = entradaManualRiderCanOperate; }

    public String getEntradaManualRiderWarningMessage() { return entradaManualRiderWarningMessage; }
    public void setEntradaManualRiderWarningMessage(String entradaManualRiderWarningMessage) { this.entradaManualRiderWarningMessage = entradaManualRiderWarningMessage; }

    public boolean isEntradaManualRiderLargo() {
        return "LARGO".equalsIgnoreCase(this.entradaManualRiderDirection);
    }

    public String getEntradaManualRiderAccion() {
        return "LARGO".equalsIgnoreCase(this.entradaManualRiderDirection) ? "COMPRA" : "VENTA";
    }

    public String getFormattedEntradaManualRiderPrice() {
        return String.format(java.util.Locale.US, "%,.5f", entradaManualRiderPrice != null ? entradaManualRiderPrice : 0.0);
    }

    public String getFormattedEntradaManualRiderNotional() {
        return String.format(java.util.Locale.US, "$%,.2f USD", entradaManualRiderNotional != null ? entradaManualRiderNotional : 0.0);
    }

    public String getFormattedEntradaManualRiderMargin() {
        return String.format(java.util.Locale.US, "$%,.2f USD", entradaManualRiderMargin != null ? entradaManualRiderMargin : 0.0);
    }

    public String getFormattedEntradaManualRiderBudget() {
        return String.format(java.util.Locale.US, "$%,.2f USD", entradaManualRiderEntryBudget != null ? entradaManualRiderEntryBudget : 0.0);
    }

    public String getFormattedEntradaManualRiderCurrentIndicator() {
        return String.format(java.util.Locale.US, "%,.1f%%", entradaManualRiderCurrentIndicator != null ? entradaManualRiderCurrentIndicator : 0.0);
    }

    public String getFormattedEntradaManualRiderProjectedIndicator() {
        return String.format(java.util.Locale.US, "%,.1f%%", entradaManualRiderProjectedIndicator != null ? entradaManualRiderProjectedIndicator : 0.0);
    }

    public String getFormattedEntradaManualRiderMinMargin() {
        return String.format(java.util.Locale.US, "%,.0f%%", entradaManualRiderMinMarginRequired != null ? entradaManualRiderMinMarginRequired : 200.0);
    }

    public void abrirEntradaManualRider() {
        if (isCartHasActivePosition()) {
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(
                            javax.faces.application.FacesMessage.SEVERITY_WARN,
                            "Posición en Curso",
                            "Ya existe una posición abierta para " + this.selectedCartPair + ". No se permite abrir otra operación."));
            return;
        }
        this.entradaManualRiderSymbol = (this.selectedCartPair != null && !this.selectedCartPair.trim().isEmpty())
                ? this.selectedCartPair.trim() : "EUR/USD";
        this.entradaManualRiderUnits = null;
        this.entradaManualRiderDirection = "LARGO";
        actualizarPreviewEntradaManualRider();
    }

    public void toggleEntradaManualRiderDireccion() {
        if ("LARGO".equalsIgnoreCase(this.entradaManualRiderDirection)) {
            this.entradaManualRiderDirection = "CORTO";
        } else {
            this.entradaManualRiderDirection = "LARGO";
        }
        actualizarPreviewEntradaManualRider();
    }

    public void onEntradaManualRiderUnitsChange() {
        actualizarPreviewEntradaManualRider();
    }

    public void resetEntradaManualRiderUnits() {
        this.entradaManualRiderUnits = this.entradaManualRiderRecommendedUnits;
        actualizarPreviewEntradaManualRider();
    }

    public void actualizarPreviewEntradaManualRider() {
        Integer accId = selectedAccountId;
        if (accId == null || accId == 0) {
            accId = 2;
        }
        try {
            RestTemplate restTemplate = SHARED_REST_TEMPLATE;
            org.springframework.http.HttpHeaders headers = new org.springframework.http.HttpHeaders();
            headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);

            java.util.Map<String, Object> payload = new java.util.HashMap<>();
            payload.put("idCuenta", accId);
            payload.put("symbol", this.entradaManualRiderSymbol);
            payload.put("direction", this.entradaManualRiderDirection != null ? this.entradaManualRiderDirection : "LARGO");
            if (this.entradaManualRiderUnits != null && this.entradaManualRiderUnits > 0) {
                payload.put("units", this.entradaManualRiderUnits);
            }

            String url = backendUrl + "/api/v1/trades/preview-manual-rider";
            org.springframework.http.HttpEntity<java.util.Map<String, Object>> requestEntity = new org.springframework.http.HttpEntity<>(payload, headers);
            org.springframework.http.ResponseEntity<String> response = restTemplate.postForEntity(url, requestEntity, String.class);

            if (response.getStatusCode().is2xxSuccessful() && response.getBody() != null) {
                ObjectMapper mapper = SHARED_MAPPER;
                JsonNode root = mapper.readTree(response.getBody());

                this.entradaManualRiderDirection = root.path("direction").asText("LARGO");
                this.entradaManualRiderPrice = root.path("price").asDouble(0.0);
                this.entradaManualRiderRiesgoPct = root.path("riesgoPorOperacion").asDouble(1.0);
                this.entradaManualRiderEntryBudget = root.path("entryBudget").asDouble(0.0);
                this.entradaManualRiderRecommendedUnits = root.path("recommendedUnits").asDouble(1.0);
                if (this.entradaManualRiderUnits == null || this.entradaManualRiderUnits <= 0) {
                    this.entradaManualRiderUnits = this.entradaManualRiderRecommendedUnits;
                }
                this.entradaManualRiderNotional = root.path("notional").asDouble(0.0);
                this.entradaManualRiderMargin = root.path("marginUsed").asDouble(0.0);

                this.entradaManualRiderAccountCapital = root.path("accountCapital").asDouble(0.0);
                this.entradaManualRiderAccountEquity = root.path("accountEquity").asDouble(0.0);
                this.entradaManualRiderAvailableEquity = root.path("availableEquity").asDouble(0.0);
                this.entradaManualRiderCurrentMargin = root.path("currentMargin").asDouble(0.0);
                this.entradaManualRiderCurrentIndicator = root.path("currentMarginIndicator").asDouble(0.0);
                this.entradaManualRiderProjectedMargin = root.path("projectedMargin").asDouble(0.0);
                this.entradaManualRiderProjectedIndicator = root.path("projectedMarginIndicator").asDouble(0.0);
                this.entradaManualRiderMinMarginRequired = root.path("minMarginRequired").asDouble(200.0);
                this.entradaManualRiderCanOperate = root.path("canOperate").asBoolean(true);
                this.entradaManualRiderAllowed = root.path("isAllowed").asBoolean(false);
                this.entradaManualRiderWarningMessage = root.hasNonNull("warningMessage") ? root.path("warningMessage").asText() : null;
            }
        } catch (Exception ex) {
            log.error("Error al actualizar preview de entrada manual RIDER: {}", ex.getMessage(), ex);
            this.entradaManualRiderAllowed = false;
            this.entradaManualRiderWarningMessage = "Error al calcular margen: " + ex.getMessage();
        }
    }

    public void ejecutarEntradaManualRider() {
        if (isCartHasActivePosition()) {
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(
                            javax.faces.application.FacesMessage.SEVERITY_ERROR,
                            "Orden Bloqueada",
                            "Ya existe una posición abierta para " + this.entradaManualRiderSymbol + " en curso."));
            return;
        }

        if (!this.entradaManualRiderAllowed) {
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(
                            javax.faces.application.FacesMessage.SEVERITY_ERROR,
                            "Orden Bloqueada",
                            this.entradaManualRiderWarningMessage != null ? this.entradaManualRiderWarningMessage : "La orden rebasa el Indicador de Margen Mínimo permitido."));
            return;
        }

        Integer accId = selectedAccountId;
        if (accId == null || accId == 0) {
            accId = 2;
        }

        try {
            RestTemplate restTemplate = SHARED_REST_TEMPLATE;
            org.springframework.http.HttpHeaders headers = new org.springframework.http.HttpHeaders();
            headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);

            java.util.Map<String, Object> payload = new java.util.HashMap<>();
            payload.put("idCuenta", accId);
            payload.put("symbol", this.entradaManualRiderSymbol);
            payload.put("direction", this.entradaManualRiderDirection);
            payload.put("units", this.entradaManualRiderUnits);
            payload.put("setup", this.entradaManualRiderSymbol);
            payload.put("timeframe", (this.cartTimeframe != null && !this.cartTimeframe.isEmpty()) ? this.cartTimeframe : "1h");

            String url = backendUrl + "/api/v1/trades/open-manual-rider";
            org.springframework.http.HttpEntity<java.util.Map<String, Object>> requestEntity = new org.springframework.http.HttpEntity<>(payload, headers);
            org.springframework.http.ResponseEntity<String> response = restTemplate.postForEntity(url, requestEntity, String.class);

            if (response.getStatusCode().is2xxSuccessful()) {
                javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                        new javax.faces.application.FacesMessage(
                                javax.faces.application.FacesMessage.SEVERITY_INFO,
                                "Entrada RIDER Ejecutada con Éxito",
                                "Se ha enviado y confirmado la orden de " + this.entradaManualRiderSymbol + " (" + this.entradaManualRiderDirection + ") en FOREX.com."));

                org.primefaces.PrimeFaces.current().executeScript("PF('entradaManualRiderDlg').hide();");
                loadUserCartList();
                loadCartActiveCycles();
                loadAllActiveCycles();
                analyzeCartPair();
            } else {
                javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                        new javax.faces.application.FacesMessage(
                                javax.faces.application.FacesMessage.SEVERITY_ERROR,
                                "Error al Ejecutar Orden RIDER",
                                "El servidor devolvió estado " + response.getStatusCodeValue()));
            }
        } catch (org.springframework.web.client.HttpStatusCodeException httpEx) {
            log.error("Error HTTP al ejecutar entrada manual RIDER: {}", httpEx.getResponseBodyAsString());
            String errDetail = httpEx.getResponseBodyAsString();
            try {
                ObjectMapper mapper = SHARED_MAPPER;
                JsonNode errNode = mapper.readTree(errDetail);
                if (errNode.has("detail")) {
                    errDetail = errNode.path("detail").asText();
                }
            } catch (Exception eJson) {}
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(
                            javax.faces.application.FacesMessage.SEVERITY_ERROR,
                            "Orden Rechazada",
                            errDetail));
        } catch (Exception ex) {
            log.error("Excepción al ejecutar entrada manual RIDER: {}", ex.getMessage(), ex);
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(
                            javax.faces.application.FacesMessage.SEVERITY_ERROR,
                            "Error del Sistema",
                            ex.getMessage()));
        }
    }

    // =========================================================================
    // SECCIÓN ESTRATEGIA 4: BREAKOUT (Ruptura de Rango Apertura NY / Londres)
    // =========================================================================

    private int activeBreakoutTabIndex = 0;
    private String activeBreakoutAccordionIndex = "0";
    private List<UserRatioDto> userBreakoutList = new ArrayList<>();
    private UserRatioDto selectedUserBreakout;
    private Integer currentBreakoutId;
    private boolean breakoutExistsInDb = false;
    private boolean breakoutHasActiveTradesInDb = false;
    private String selectedBreakoutPair = "EUR/USD";
    private String breakoutTimeframe = "5min";
    private Integer breakoutDaysBack = 60;
    private String breakoutSesion = "NY";
    private String breakoutHoraInicio = "09:30";
    private Integer breakoutDuracionRangoMin = 15;
    private String breakoutHoraFin = "12:00";
    private Double breakoutMinRr = 1.0;
    private Double breakoutMaxRr = 2.0;
    private boolean breakoutOperar = true;
    private String breakoutAccionCierre = "Continua";
    private String breakoutTipoCierre = "Estructural";
    private String breakoutModoEntrada = "OB_RETEST";
    private boolean breakoutUsarBreakEven = true;
    private boolean breakoutUsarTSL = false;
    private boolean breakoutUsarEma200 = true;
    private boolean breakoutUsarImpulseMacd = true;
    private Double breakoutCuerpoVelaMin = 0.60;
    private Double breakoutMultiplicadorRiesgo = 1.0;

    private String breakoutHistoryJson = "[]";
    private String breakoutRangeJson = "{}";
    private String breakoutZoomJson = "{}";
    private String breakoutActiveTradesJson = "[]";
    private String breakoutSignalsJson = "[]";
    private ActiveCycleSummaryDto breakoutActiveCycleSummary = new ActiveCycleSummaryDto();
    private String breakoutActiveCycleSummaryJson = "{}";

    private String breakoutRealTradesJson = "[]";
    private RealTradesSummaryDto breakoutRealTradesSummary = new RealTradesSummaryDto();
    private String breakoutRealTradesEquityCurveJson = "[]";
    private List<RealTradeItemDto> breakoutRealTradesList = new ArrayList<>();
    private java.util.Date breakoutRealTradesStartDate = new java.util.Date(System.currentTimeMillis() - 7L * 24 * 3600 * 1000);
    private java.util.Date breakoutRealTradesEndDate = new java.util.Date();

    private String breakoutBtHistoryJson = "[]";
    private String breakoutBtTradesJson = "[]";
    private String breakoutBtEquityCurveJson = "[]";
    private List<SignalTradeDto> breakoutBtTradesList = new ArrayList<>();
    private SignalBacktestMetricsDto breakoutBtMetrics = new SignalBacktestMetricsDto();
    private String breakoutBtStartDate = "-";
    private String breakoutBtEndDate = "-";
    private Integer breakoutBtTotalBars = 0;
    private Integer breakoutBtTotalDays = 0;
    private Double breakoutBtInitialCapital = 1000.0;
    private Double breakoutBtAllocationPct = 1.0;

    private List<BreakoutOptimizerDto> breakoutOptimizerList = new ArrayList<>();

    public int getActiveBreakoutTabIndex() { return activeBreakoutTabIndex; }
    public void setActiveBreakoutTabIndex(int activeBreakoutTabIndex) { this.activeBreakoutTabIndex = activeBreakoutTabIndex; }

    public String getActiveBreakoutAccordionIndex() { return activeBreakoutAccordionIndex; }
    public void setActiveBreakoutAccordionIndex(String activeBreakoutAccordionIndex) { this.activeBreakoutAccordionIndex = activeBreakoutAccordionIndex; }

    public void onBreakoutTabChange(org.primefaces.event.TabChangeEvent event) {
        if (event != null && event.getComponent() instanceof org.primefaces.component.tabview.TabView) {
            org.primefaces.component.tabview.TabView tv = (org.primefaces.component.tabview.TabView) event.getComponent();
            this.activeBreakoutTabIndex = tv.getActiveIndex();
            if (this.activeBreakoutTabIndex == 3) {
                loadBreakoutRealTradesMovimientos();
            }
        }
    }

    public void onBreakoutAccordionTabChange(org.primefaces.event.TabChangeEvent event) {
        if (event != null && event.getComponent() instanceof org.primefaces.component.accordionpanel.AccordionPanel) {
            org.primefaces.component.accordionpanel.AccordionPanel ap = (org.primefaces.component.accordionpanel.AccordionPanel) event.getComponent();
            this.activeBreakoutAccordionIndex = ap.getActiveIndex();
            if ("2".equals(this.activeBreakoutAccordionIndex)) {
                loadBreakoutActiveCycles();
            }
        }
    }

    public List<UserRatioDto> getUserBreakoutList() { return userBreakoutList; }
    public void setUserBreakoutList(List<UserRatioDto> userBreakoutList) { this.userBreakoutList = userBreakoutList; }

    public UserRatioDto getSelectedUserBreakout() { return selectedUserBreakout; }
    public void setSelectedUserBreakout(UserRatioDto selectedUserBreakout) { this.selectedUserBreakout = selectedUserBreakout; }

    public Integer getCurrentBreakoutId() { return currentBreakoutId; }
    public void setCurrentBreakoutId(Integer currentBreakoutId) { this.currentBreakoutId = currentBreakoutId; }

    public boolean isBreakoutExistsInDb() { return breakoutExistsInDb; }
    public void setBreakoutExistsInDb(boolean breakoutExistsInDb) { this.breakoutExistsInDb = breakoutExistsInDb; }

    public boolean isBreakoutHasActiveTradesInDb() { return breakoutHasActiveTradesInDb; }
    public void setBreakoutHasActiveTradesInDb(boolean breakoutHasActiveTradesInDb) { this.breakoutHasActiveTradesInDb = breakoutHasActiveTradesInDb; }

    public String getSelectedBreakoutPair() { return selectedBreakoutPair != null ? selectedBreakoutPair : "EUR/USD"; }
    public void setSelectedBreakoutPair(String selectedBreakoutPair) { this.selectedBreakoutPair = selectedBreakoutPair; }

    public String getBreakoutTimeframe() { return breakoutTimeframe != null ? breakoutTimeframe : "5min"; }
    public void setBreakoutTimeframe(String breakoutTimeframe) { this.breakoutTimeframe = breakoutTimeframe; }

    public Integer getBreakoutDaysBack() { return breakoutDaysBack != null ? breakoutDaysBack : 60; }
    public void setBreakoutDaysBack(Integer breakoutDaysBack) { this.breakoutDaysBack = breakoutDaysBack; }

    public String getBreakoutSesion() { return breakoutSesion != null ? breakoutSesion : "NY"; }
    public void setBreakoutSesion(String breakoutSesion) { this.breakoutSesion = breakoutSesion; }

    public void onBreakoutSesionChange() {
        if ("LONDRES".equalsIgnoreCase(this.breakoutSesion)) {
            if ("09:30".equals(this.breakoutHoraInicio) || "08:30".equals(this.breakoutHoraInicio)) {
                this.breakoutHoraInicio = "08:00";
            }
            if ("12:00".equals(this.breakoutHoraFin) || "11:00".equals(this.breakoutHoraFin)) {
                this.breakoutHoraFin = "11:30";
            }
        } else {
            if ("08:00".equals(this.breakoutHoraInicio)) {
                this.breakoutHoraInicio = "09:30";
            }
            if ("11:30".equals(this.breakoutHoraFin)) {
                this.breakoutHoraFin = "12:00";
            }
        }
        analyzeBreakoutPair();
    }

    public String getBreakoutHoraInicio() { return breakoutHoraInicio != null ? breakoutHoraInicio : "09:30"; }
    public void setBreakoutHoraInicio(String breakoutHoraInicio) { this.breakoutHoraInicio = breakoutHoraInicio; }

    public Integer getBreakoutDuracionRangoMin() { return breakoutDuracionRangoMin != null ? breakoutDuracionRangoMin : 15; }
    public void setBreakoutDuracionRangoMin(Integer breakoutDuracionRangoMin) { this.breakoutDuracionRangoMin = breakoutDuracionRangoMin; }

    public String getBreakoutHoraFin() { return breakoutHoraFin != null ? breakoutHoraFin : "12:00"; }
    public void setBreakoutHoraFin(String breakoutHoraFin) { this.breakoutHoraFin = breakoutHoraFin; }

    public Double getBreakoutMinRr() { return breakoutMinRr != null ? breakoutMinRr : 1.0; }
    public void setBreakoutMinRr(Double breakoutMinRr) { this.breakoutMinRr = breakoutMinRr; }

    public Double getBreakoutMaxRr() { return breakoutMaxRr != null ? breakoutMaxRr : 2.0; }
    public void setBreakoutMaxRr(Double breakoutMaxRr) { this.breakoutMaxRr = breakoutMaxRr; }

    public boolean isBreakoutOperar() { return breakoutOperar; }
    public void setBreakoutOperar(boolean breakoutOperar) { this.breakoutOperar = breakoutOperar; }

    public String getBreakoutAccionCierre() { return breakoutAccionCierre != null ? breakoutAccionCierre : "Continua"; }
    public void setBreakoutAccionCierre(String breakoutAccionCierre) { this.breakoutAccionCierre = breakoutAccionCierre; }

    public String getBreakoutTipoCierre() { return breakoutTipoCierre != null ? breakoutTipoCierre : "Estructural"; }
    public void setBreakoutTipoCierre(String breakoutTipoCierre) { this.breakoutTipoCierre = breakoutTipoCierre; }
    public String getBreakoutModoEntrada() { return (breakoutModoEntrada != null && !breakoutModoEntrada.trim().isEmpty()) ? breakoutModoEntrada : "OB_RETEST"; }
    public void setBreakoutModoEntrada(String breakoutModoEntrada) { this.breakoutModoEntrada = breakoutModoEntrada; }

    public boolean isBreakoutUsarBreakEven() { return breakoutUsarBreakEven; }
    public void setBreakoutUsarBreakEven(boolean breakoutUsarBreakEven) { this.breakoutUsarBreakEven = breakoutUsarBreakEven; }

    public boolean isBreakoutUsarTSL() { return breakoutUsarTSL; }
    public void setBreakoutUsarTSL(boolean breakoutUsarTSL) { this.breakoutUsarTSL = breakoutUsarTSL; }

    public boolean isBreakoutUsarEma200() { return breakoutUsarEma200; }
    public void setBreakoutUsarEma200(boolean breakoutUsarEma200) { this.breakoutUsarEma200 = breakoutUsarEma200; }

    public boolean isBreakoutUsarImpulseMacd() { return breakoutUsarImpulseMacd; }
    public void setBreakoutUsarImpulseMacd(boolean breakoutUsarImpulseMacd) { this.breakoutUsarImpulseMacd = breakoutUsarImpulseMacd; }

    public Double getBreakoutCuerpoVelaMin() { return breakoutCuerpoVelaMin != null ? breakoutCuerpoVelaMin : 0.60; }
    public void setBreakoutCuerpoVelaMin(Double breakoutCuerpoVelaMin) { this.breakoutCuerpoVelaMin = breakoutCuerpoVelaMin; }

    public Double getBreakoutMultiplicadorRiesgo() { return breakoutMultiplicadorRiesgo != null ? breakoutMultiplicadorRiesgo : 1.0; }
    public void setBreakoutMultiplicadorRiesgo(Double breakoutMultiplicadorRiesgo) { this.breakoutMultiplicadorRiesgo = breakoutMultiplicadorRiesgo; }

    public String getBreakoutHistoryJson() { return breakoutHistoryJson != null ? breakoutHistoryJson : "[]"; }
    public void setBreakoutHistoryJson(String breakoutHistoryJson) { this.breakoutHistoryJson = breakoutHistoryJson; }

    public String getBreakoutRangeJson() { return breakoutRangeJson != null ? breakoutRangeJson : "{}"; }
    public void setBreakoutRangeJson(String breakoutRangeJson) { this.breakoutRangeJson = breakoutRangeJson; }

    public String getBreakoutZoomJson() { return breakoutZoomJson != null ? breakoutZoomJson : "{}"; }
    public void setBreakoutZoomJson(String breakoutZoomJson) { this.breakoutZoomJson = breakoutZoomJson; }

    public String getBreakoutActiveTradesJson() { return breakoutActiveTradesJson != null ? breakoutActiveTradesJson : "[]"; }
    public void setBreakoutActiveTradesJson(String breakoutActiveTradesJson) { this.breakoutActiveTradesJson = breakoutActiveTradesJson; }

    public String getBreakoutSignalsJson() { return breakoutSignalsJson != null ? breakoutSignalsJson : "[]"; }
    public void setBreakoutSignalsJson(String breakoutSignalsJson) { this.breakoutSignalsJson = breakoutSignalsJson; }

    public ActiveCycleSummaryDto getBreakoutActiveCycleSummary() { return breakoutActiveCycleSummary; }
    public void setBreakoutActiveCycleSummary(ActiveCycleSummaryDto breakoutActiveCycleSummary) { this.breakoutActiveCycleSummary = breakoutActiveCycleSummary; }

    public String getBreakoutActiveCycleSummaryJson() { return breakoutActiveCycleSummaryJson; }
    public void setBreakoutActiveCycleSummaryJson(String breakoutActiveCycleSummaryJson) { this.breakoutActiveCycleSummaryJson = breakoutActiveCycleSummaryJson; }

    public String getBreakoutRealTradesJson() { return breakoutRealTradesJson != null ? breakoutRealTradesJson : "[]"; }
    public void setBreakoutRealTradesJson(String breakoutRealTradesJson) { this.breakoutRealTradesJson = breakoutRealTradesJson; }

    public RealTradesSummaryDto getBreakoutRealTradesSummary() { return breakoutRealTradesSummary; }
    public void setBreakoutRealTradesSummary(RealTradesSummaryDto breakoutRealTradesSummary) { this.breakoutRealTradesSummary = breakoutRealTradesSummary; }

    public String getBreakoutRealTradesEquityCurveJson() { return breakoutRealTradesEquityCurveJson != null ? breakoutRealTradesEquityCurveJson : "[]"; }
    public void setBreakoutRealTradesEquityCurveJson(String breakoutRealTradesEquityCurveJson) { this.breakoutRealTradesEquityCurveJson = breakoutRealTradesEquityCurveJson; }

    public List<RealTradeItemDto> getBreakoutRealTradesList() { return breakoutRealTradesList; }
    public void setBreakoutRealTradesList(List<RealTradeItemDto> breakoutRealTradesList) { this.breakoutRealTradesList = breakoutRealTradesList; }

    public java.util.Date getBreakoutRealTradesStartDate() { return breakoutRealTradesStartDate; }
    public void setBreakoutRealTradesStartDate(java.util.Date breakoutRealTradesStartDate) { this.breakoutRealTradesStartDate = breakoutRealTradesStartDate; }

    public java.util.Date getBreakoutRealTradesEndDate() { return breakoutRealTradesEndDate; }
    public void setBreakoutRealTradesEndDate(java.util.Date breakoutRealTradesEndDate) { this.breakoutRealTradesEndDate = breakoutRealTradesEndDate; }

    public String getBreakoutBtHistoryJson() { return breakoutBtHistoryJson != null ? breakoutBtHistoryJson : "[]"; }
    public void setBreakoutBtHistoryJson(String breakoutBtHistoryJson) { this.breakoutBtHistoryJson = breakoutBtHistoryJson; }

    public String getBreakoutBtTradesJson() { return breakoutBtTradesJson != null ? breakoutBtTradesJson : "[]"; }
    public void setBreakoutBtTradesJson(String breakoutBtTradesJson) { this.breakoutBtTradesJson = breakoutBtTradesJson; }

    public String getBreakoutBtEquityCurveJson() { return breakoutBtEquityCurveJson != null ? breakoutBtEquityCurveJson : "[]"; }
    public void setBreakoutBtEquityCurveJson(String breakoutBtEquityCurveJson) { this.breakoutBtEquityCurveJson = breakoutBtEquityCurveJson; }

    public List<SignalTradeDto> getBreakoutBtTradesList() { return breakoutBtTradesList; }
    public void setBreakoutBtTradesList(List<SignalTradeDto> breakoutBtTradesList) { this.breakoutBtTradesList = breakoutBtTradesList; }

    public SignalBacktestMetricsDto getBreakoutBtMetrics() { return breakoutBtMetrics; }
    public void setBreakoutBtMetrics(SignalBacktestMetricsDto breakoutBtMetrics) { this.breakoutBtMetrics = breakoutBtMetrics; }

    public String getBreakoutBtStartDate() { return breakoutBtStartDate; }
    public void setBreakoutBtStartDate(String breakoutBtStartDate) { this.breakoutBtStartDate = breakoutBtStartDate; }

    public String getBreakoutBtEndDate() { return breakoutBtEndDate; }
    public void setBreakoutBtEndDate(String breakoutBtEndDate) { this.breakoutBtEndDate = breakoutBtEndDate; }

    public Integer getBreakoutBtTotalBars() { return breakoutBtTotalBars; }
    public void setBreakoutBtTotalBars(Integer breakoutBtTotalBars) { this.breakoutBtTotalBars = breakoutBtTotalBars; }

    public Integer getBreakoutBtTotalDays() { return breakoutBtTotalDays; }
    public void setBreakoutBtTotalDays(Integer breakoutBtTotalDays) { this.breakoutBtTotalDays = breakoutBtTotalDays; }

    public Double getBreakoutBtInitialCapital() { return breakoutBtInitialCapital; }
    public void setBreakoutBtInitialCapital(Double breakoutBtInitialCapital) { this.breakoutBtInitialCapital = breakoutBtInitialCapital; }

    public Double getBreakoutBtAllocationPct() { return breakoutBtAllocationPct; }
    public void setBreakoutBtAllocationPct(Double breakoutBtAllocationPct) { this.breakoutBtAllocationPct = breakoutBtAllocationPct; }

    public List<BreakoutOptimizerDto> getBreakoutOptimizerList() { return breakoutOptimizerList; }
    public void setBreakoutOptimizerList(List<BreakoutOptimizerDto> breakoutOptimizerList) { this.breakoutOptimizerList = breakoutOptimizerList; }

    public String getBreakoutCalibrationTabTitle() {
        return (this.currentBreakoutId != null && this.currentBreakoutId > 0)
                ? ("2. Calibración " + this.currentBreakoutId + " (" + (this.selectedBreakoutPair != null ? this.selectedBreakoutPair : "") + ")")
                : ("2. Calibración (" + (this.selectedBreakoutPair != null ? this.selectedBreakoutPair : "") + ")");
    }

    public void initBreakoutState() {
        try {
            loadUserBreakoutList();
            loadBreakoutActiveCycles();

            if (this.userBreakoutList != null && !this.userBreakoutList.isEmpty()) {
                onSelectUserBreakout(this.userBreakoutList.get(0));
            } else {
                if (this.selectedBreakoutPair == null || this.selectedBreakoutPair.trim().isEmpty()) {
                    this.selectedBreakoutPair = "EUR/USD";
                }
                this.breakoutExistsInDb = false;
                this.currentBreakoutId = null;
                this.breakoutOperar = true;
                analyzeBreakoutPair();
                loadBreakoutRealTradesMovimientos();
            }
        } catch (Exception e) {
            log.warn("Error inicializando estado de BREAKOUT: {}", e.getMessage());
        }
    }

    public void loadUserBreakoutList() {
        try {
            Integer userId = (securityBean != null && securityBean.getSelectedUserId() != null)
                    ? securityBean.getSelectedUserId()
                    : (securityBean != null ? securityBean.getIdUsuario() : 1);
            if (userId == null) userId = 1;

            RestTemplate restTemplate = SHARED_REST_TEMPLATE;
            ObjectMapper mapper = SHARED_MAPPER;
            String url = backendUrl + "/api/v1/user-breakout/" + userId + (selectedAccountId != null ? "?idCuenta=" + selectedAccountId : "");
            String responseStr = restTemplate.getForObject(url, String.class);
            List<UserRatioDto> list = new ArrayList<>();
            if (responseStr != null && !responseStr.isEmpty()) {
                JsonNode rootNode = mapper.readTree(responseStr);
                if (rootNode.isArray()) {
                    for (JsonNode item : rootNode) {
                        UserRatioDto dto = new UserRatioDto();
                        dto.setId(item.path("id").asInt(0));
                        dto.setIdUsuario(item.path("idUsuario").asInt(userId));
                        dto.setIdCuenta(item.path("idCuenta").asInt(selectedAccountId != null ? selectedAccountId : 1));
                        String sym = item.path("symbol").asText("EUR/USD");
                        dto.setNumerador(sym);
                        dto.setDenominador("");
                        dto.setTemporalidad(item.path("Temporalidad").asText("5min"));
                        dto.setPeriodo(item.path("periodo").asInt(180));
                        dto.setSesion(item.path("sesion").asText("NY"));
                        dto.setHoraInicio(item.path("horaInicio").asText("09:30"));
                        dto.setDuracionRangoMin(item.path("duracionRangoMin").asInt(15));
                        dto.setHoraFin(item.path("horaFin").asText("12:00"));
                        dto.setMinRr(item.path("minRr").asDouble(1.0));
                        dto.setMaxRr(item.path("maxRr").asDouble(2.0));
                        dto.setOperar(item.path("operar").asBoolean(true));
                        dto.setHasOpenTrades(item.path("hasOpenTrades").asBoolean(false));
                        dto.setAccionCierre(item.path("accionCierre").asText("Continua"));
                        dto.setTipoCierre(item.path("tipoCierre").asText("Estructural"));
                        dto.setModoEntrada(item.path("modoEntrada").asText("OB_RETEST"));
                        dto.setUsarBreakEven(item.path("usarBreakEven").asBoolean(true));
                        dto.setUsarTSL(item.path("usarTSL").asBoolean(false));
                        dto.setUsarEma200(item.path("usarEma200").asBoolean(true));
                        dto.setUsarImpulseMacd(item.path("usarImpulseMacd").asBoolean(true));
                        dto.setCuerpoVelaMin(item.path("cuerpoVelaMin").asDouble(0.60));
                        dto.setMultiplicadorRiesgo(item.path("multiplicadorRiesgo").asDouble(1.0));
                        dto.setOrigen(item.path("origen").asText("MANUAL"));
                        dto.setEstadoRecomendacion(item.path("estadoRecomendacion").asText("MANUAL"));
                        dto.setFechaRecomendacion(item.path("fechaRecomendacion").asText(null));
                        dto.setPnlPct(item.path("pnlPct").asDouble(0.0));
                        dto.setTotalWeekMargin(item.path("totalWeekMargin").asDouble(0.0));
                        dto.setCompatible(item.path("compatible").asBoolean(true));
                        dto.setInsufficientCapital(item.path("insufficientCapital").asBoolean(false));
                        dto.setInsufficientCapitalReason(item.path("insufficientCapitalReason").asText(""));
                        dto.setLossUsdAlert(item.path("lossUsdAlert").asBoolean(false));
                        dto.setLossUsdLimit(item.path("lossUsdLimit").asDouble(0.0));
                        dto.setPorcentajePerdida(item.path("porcentajePerdida").asDouble(1.5));
                        dto.setPriorityRank(item.path("priorityRank").asInt(999999));
                        dto.setIncompatibleReason(item.path("incompatibleReason").asText(""));
                        dto.setNetProfit(item.path("netProfit").asDouble(0.0));
                        dto.setOpenPnl(item.path("openPnl").asDouble(0.0));
                        dto.setClosedTrades(item.path("closedTrades").asInt(0));
                        dto.setOpenTrades(item.path("openTrades").asInt(0));
                        dto.setWinningTrades(item.path("winningTrades").asInt(0));
                        dto.setWinRate(item.path("winRate").asDouble(0.0));
                        list.add(dto);
                    }
                }
            }
            sortSec1ByPlaDescThenAlpha(list);
            this.userBreakoutList = list;
        } catch (Exception e) {
            log.error("Error al cargar lista de userBREAKOUT: {}", e.getMessage(), e);
        }
    }

    public void onBreakoutRowSelect(org.primefaces.event.SelectEvent<UserRatioDto> event) {
        if (event != null && event.getObject() != null) {
            onSelectUserBreakout(event.getObject());
        }
    }

    public void onSelectUserBreakout(UserRatioDto dto) {
        if (dto == null) return;
        this.selectedUserBreakout = dto;
        this.currentBreakoutId = dto.getId();
        if (dto.getIdCuenta() != null) {
            this.selectedAccountId = dto.getIdCuenta();
        }
        this.selectedBreakoutPair = dto.getNumerador();
        this.breakoutTimeframe = dto.getTemporalidad() != null ? dto.getTemporalidad() : "5min";
        this.breakoutDaysBack = dto.getPeriodo() != null ? dto.getPeriodo() : 180;
        this.breakoutSesion = dto.getSesion() != null ? dto.getSesion() : "NY";
        this.breakoutHoraInicio = dto.getHoraInicio() != null ? dto.getHoraInicio() : "08:30";
        this.breakoutDuracionRangoMin = dto.getDuracionRangoMin() != null ? dto.getDuracionRangoMin() : 15;
        this.breakoutHoraFin = dto.getHoraFin() != null ? dto.getHoraFin() : "11:00";
        this.breakoutMinRr = dto.getMinRr() != null ? dto.getMinRr() : 1.0;
        this.breakoutMaxRr = dto.getMaxRr() != null ? dto.getMaxRr() : 2.0;
        this.breakoutOperar = Boolean.TRUE.equals(dto.getOperar());
        this.breakoutAccionCierre = dto.getAccionCierre() != null ? dto.getAccionCierre() : "Continua";
        this.breakoutTipoCierre = dto.getTipoCierre() != null ? dto.getTipoCierre() : "Estructural";
        this.breakoutModoEntrada = dto.getModoEntrada() != null ? dto.getModoEntrada() : "OB_RETEST";
        this.breakoutUsarBreakEven = dto.getUsarBreakEven() != null ? dto.getUsarBreakEven() : true;
        this.breakoutUsarTSL = dto.getUsarTSL() != null ? dto.getUsarTSL() : false;
        this.breakoutUsarEma200 = dto.getUsarEma200() != null ? dto.getUsarEma200() : true;
        this.breakoutUsarImpulseMacd = dto.getUsarImpulseMacd() != null ? dto.getUsarImpulseMacd() : true;
        this.breakoutCuerpoVelaMin = dto.getCuerpoVelaMin() != null ? dto.getCuerpoVelaMin() : 0.60;
        this.breakoutMultiplicadorRiesgo = dto.getMultiplicadorRiesgo() != null ? dto.getMultiplicadorRiesgo() : 1.0;
        this.breakoutExistsInDb = true;
        this.breakoutHasActiveTradesInDb = Boolean.TRUE.equals(dto.getHasOpenTrades());
        this.breakoutActiveTradesJson = "[]";
        this.breakoutActiveCycleSummary = new ActiveCycleSummaryDto();
        this.activeBreakoutAccordionIndex = "1";

        loadBreakoutActiveCycles();
        analyzeBreakoutPair();
        loadBreakoutRealTradesMovimientos();
    }

    public void onSelectUserBreakoutBySymbol(String symbol) {
        if (symbol == null || symbol.trim().isEmpty()) return;
        if (this.userBreakoutList != null) {
            for (UserRatioDto u : this.userBreakoutList) {
                if (symbol.equalsIgnoreCase(u.getNumerador())) {
                    onSelectUserBreakout(u);
                    return;
                }
            }
        }
        this.selectedBreakoutPair = symbol;
        this.breakoutExistsInDb = false;
        analyzeBreakoutPair();
        loadBreakoutRealTradesMovimientos();
    }

    public void onBreakoutSymbolChange() {
        try {
            Integer userId = (securityBean != null && securityBean.getSelectedUserId() != null)
                    ? securityBean.getSelectedUserId()
                    : (securityBean != null ? securityBean.getIdUsuario() : 1);
            String encSym = java.net.URLEncoder.encode(this.selectedBreakoutPair != null ? this.selectedBreakoutPair : "EUR/USD", "UTF-8");
            String url = backendUrl + "/api/v1/user-breakout/buscar?symbol=" + encSym
                    + (selectedAccountId != null ? "&idCuenta=" + selectedAccountId : "&idUsuario=" + userId);
            RestTemplate restTemplate = SHARED_REST_TEMPLATE;
            String resp = restTemplate.getForObject(url, String.class);
            if (resp != null && !resp.isEmpty()) {
                ObjectMapper mapper = SHARED_MAPPER;
                JsonNode node = mapper.readTree(resp);
                this.breakoutExistsInDb = true;
                this.currentBreakoutId = node.has("id") ? node.path("id").asInt() : null;
                this.breakoutTimeframe = node.path("Temporalidad").asText("5min");
                this.breakoutDaysBack = node.path("periodo").asInt(180);
                this.breakoutSesion = node.path("sesion").asText("NY");
                this.breakoutHoraInicio = node.path("horaInicio").asText("09:30");
                this.breakoutDuracionRangoMin = node.path("duracionRangoMin").asInt(15);
                this.breakoutHoraFin = node.path("horaFin").asText("12:00");
                this.breakoutMinRr = node.path("minRr").asDouble(1.0);
                this.breakoutMaxRr = node.path("maxRr").asDouble(2.0);
                this.breakoutOperar = node.path("operar").asBoolean(true);
                this.breakoutAccionCierre = node.path("accionCierre").asText("Continua");
                this.breakoutTipoCierre = node.path("tipoCierre").asText("Estructural");
                this.breakoutModoEntrada = node.path("modoEntrada").asText("OB_RETEST");
                this.breakoutUsarBreakEven = node.path("usarBreakEven").asBoolean(true);
                this.breakoutUsarTSL = node.path("usarTSL").asBoolean(false);
                this.breakoutUsarEma200 = node.path("usarEma200").asBoolean(true);
                this.breakoutUsarImpulseMacd = node.path("usarImpulseMacd").asBoolean(true);
                this.breakoutCuerpoVelaMin = node.path("cuerpoVelaMin").asDouble(0.60);
                this.breakoutMultiplicadorRiesgo = node.path("multiplicadorRiesgo").asDouble(1.0);
            } else {
                this.breakoutExistsInDb = false;
                this.currentBreakoutId = null;
            }
        } catch (Exception e) {
            log.warn("Error en onBreakoutSymbolChange: {}", e.getMessage());
            this.breakoutExistsInDb = false;
            this.currentBreakoutId = null;
        }
        analyzeBreakoutPair();
        loadBreakoutRealTradesMovimientos();
    }

    public void pollBreakoutLive() {
        if (!"BREAKOUT".equalsIgnoreCase(this.activeStrategy)) return;
        try {
            if (this.selectedBreakoutPair == null || this.selectedBreakoutPair.trim().isEmpty()) {
                this.selectedBreakoutPair = "EUR/USD";
            }
            Integer effAccId = this.selectedAccountId != null ? this.selectedAccountId
                    : (this.selectedUserBreakout != null ? this.selectedUserBreakout.getIdCuenta() : null);
            String encSym = java.net.URLEncoder.encode(this.selectedBreakoutPair, "UTF-8");
            StringBuilder urlSb = new StringBuilder(String.format(java.util.Locale.US,
                    "%s/api/v1/breakout/analysis/%s?timeframe=%s&days=%d&live_only=true%s%s",
                    backendUrl,
                    encSym,
                    this.breakoutTimeframe != null ? this.breakoutTimeframe : "5min",
                    this.breakoutDaysBack != null ? this.breakoutDaysBack : 60,
                    effAccId != null ? ("&idCuenta=" + effAccId) : "",
                    this.breakoutMultiplicadorRiesgo != null ? ("&multiplicadorRiesgo=" + this.breakoutMultiplicadorRiesgo) : ""
            ));
            if (this.breakoutHoraInicio != null && !this.breakoutHoraInicio.trim().isEmpty()) {
                urlSb.append("&horaInicio=").append(java.net.URLEncoder.encode(this.breakoutHoraInicio.trim(), "UTF-8"));
            }
            if (this.breakoutHoraFin != null && !this.breakoutHoraFin.trim().isEmpty()) {
                urlSb.append("&horaFin=").append(java.net.URLEncoder.encode(this.breakoutHoraFin.trim(), "UTF-8"));
            }
            if (this.breakoutDuracionRangoMin != null && this.breakoutDuracionRangoMin > 0) {
                urlSb.append("&duracionRangoMin=").append(this.breakoutDuracionRangoMin);
            }
            if (this.breakoutSesion != null && !this.breakoutSesion.trim().isEmpty()) {
                urlSb.append("&sesion=").append(java.net.URLEncoder.encode(this.breakoutSesion.trim(), "UTF-8"));
            }
            if (this.breakoutMinRr != null && this.breakoutMinRr > 0) {
                urlSb.append("&minRr=").append(String.format(java.util.Locale.US, "%.2f", this.breakoutMinRr));
            }
            urlSb.append("&usarEma200=").append(this.breakoutUsarEma200);
            urlSb.append("&modoEntrada=").append(java.net.URLEncoder.encode(getBreakoutModoEntrada(), "UTF-8"));
            urlSb.append("&usarImpulseMacd=").append(this.breakoutUsarImpulseMacd);
            urlSb.append("&usarBreakEven=").append(this.breakoutUsarBreakEven);

            String resp = SHARED_REST_TEMPLATE.getForObject(urlSb.toString(), String.class);
            if (resp != null && !resp.isEmpty()) {
                JsonNode root = SHARED_MAPPER.readTree(resp);
                JsonNode hist = root.path("history");
                if (hist.isArray()) {
                    this.breakoutHistoryJson = SHARED_MAPPER.writeValueAsString(hist);
                }
                JsonNode crNode = root.path("currentRange");
                this.breakoutRangeJson = (crNode != null && !crNode.isMissingNode() && !crNode.isNull())
                        ? SHARED_MAPPER.writeValueAsString(crNode) : "{}";
                JsonNode szNode = root.path("sessionZoom");
                this.breakoutZoomJson = (szNode != null && !szNode.isMissingNode() && !szNode.isNull())
                        ? SHARED_MAPPER.writeValueAsString(szNode) : "{}";
                boolean hadActiveBreakout = this.breakoutActiveTradesJson != null
                        && !this.breakoutActiveTradesJson.trim().isEmpty()
                        && !"[]".equals(this.breakoutActiveTradesJson.trim());
                JsonNode actTradesNode = root.path("activeTrades");
                this.breakoutActiveTradesJson = (actTradesNode.isArray() && actTradesNode.size() > 0)
                        ? SHARED_MAPPER.writeValueAsString(actTradesNode) : "[]";
                JsonNode sigsNode = root.path("signals");
                this.breakoutSignalsJson = (sigsNode.isArray() && sigsNode.size() > 0)
                        ? SHARED_MAPPER.writeValueAsString(sigsNode) : "[]";
                if (hadActiveBreakout && "[]".equals(this.breakoutActiveTradesJson)) {
                    loadBreakoutRealTradesMovimientos();
                }
            }
            loadBreakoutActiveCycles();
        } catch (Exception e) {
            log.error("Error en pollBreakoutLive: {}", e.getMessage());
        }
    }

    public void analyzeBreakoutPair() {
        try {
            if (this.selectedBreakoutPair == null || this.selectedBreakoutPair.trim().isEmpty()) {
                this.selectedBreakoutPair = "EUR/USD";
            }
            Integer effAccId = this.selectedAccountId != null ? this.selectedAccountId
                    : (this.selectedUserBreakout != null ? this.selectedUserBreakout.getIdCuenta() : null);
            String encSym = java.net.URLEncoder.encode(this.selectedBreakoutPair, "UTF-8");
            StringBuilder urlSb = new StringBuilder(String.format(java.util.Locale.US,
                    "%s/api/v1/breakout/analysis/%s?timeframe=%s&days=%d%s%s",
                    backendUrl,
                    encSym,
                    this.breakoutTimeframe != null ? this.breakoutTimeframe : "5min",
                    this.breakoutDaysBack != null ? this.breakoutDaysBack : 60,
                    effAccId != null ? ("&idCuenta=" + effAccId) : "",
                    this.breakoutMultiplicadorRiesgo != null ? ("&multiplicadorRiesgo=" + this.breakoutMultiplicadorRiesgo) : ""
            ));
            if (this.breakoutHoraInicio != null && !this.breakoutHoraInicio.trim().isEmpty()) {
                urlSb.append("&horaInicio=").append(java.net.URLEncoder.encode(this.breakoutHoraInicio.trim(), "UTF-8"));
            }
            if (this.breakoutHoraFin != null && !this.breakoutHoraFin.trim().isEmpty()) {
                urlSb.append("&horaFin=").append(java.net.URLEncoder.encode(this.breakoutHoraFin.trim(), "UTF-8"));
            }
            if (this.breakoutDuracionRangoMin != null && this.breakoutDuracionRangoMin > 0) {
                urlSb.append("&duracionRangoMin=").append(this.breakoutDuracionRangoMin);
            }
            if (this.breakoutSesion != null && !this.breakoutSesion.trim().isEmpty()) {
                urlSb.append("&sesion=").append(java.net.URLEncoder.encode(this.breakoutSesion.trim(), "UTF-8"));
            }
            if (this.breakoutMinRr != null && this.breakoutMinRr > 0) {
                urlSb.append("&minRr=").append(String.format(java.util.Locale.US, "%.2f", this.breakoutMinRr));
            }
            urlSb.append("&usarEma200=").append(this.breakoutUsarEma200);
            urlSb.append("&modoEntrada=").append(java.net.URLEncoder.encode(getBreakoutModoEntrada(), "UTF-8"));
            urlSb.append("&usarImpulseMacd=").append(this.breakoutUsarImpulseMacd);
            urlSb.append("&usarBreakEven=").append(this.breakoutUsarBreakEven);
            String url = urlSb.toString();
            RestTemplate restTemplate = SHARED_REST_TEMPLATE;
            String resp = restTemplate.getForObject(url, String.class);
            if (resp != null && !resp.isEmpty()) {
                ObjectMapper mapper = SHARED_MAPPER;
                JsonNode root = mapper.readTree(resp);

                JsonNode hist = root.path("history");
                this.breakoutHistoryJson = hist.isArray() ? mapper.writeValueAsString(hist) : "[]";

                JsonNode crNode = root.path("currentRange");
                this.breakoutRangeJson = (crNode != null && !crNode.isMissingNode() && !crNode.isNull())
                        ? mapper.writeValueAsString(crNode)
                        : "{}";

                JsonNode szNode = root.path("sessionZoom");
                this.breakoutZoomJson = (szNode != null && !szNode.isMissingNode() && !szNode.isNull())
                        ? mapper.writeValueAsString(szNode)
                        : "{}";

                JsonNode actTradesNode = root.path("activeTrades");
                this.breakoutActiveTradesJson = (actTradesNode.isArray() && actTradesNode.size() > 0)
                        ? mapper.writeValueAsString(actTradesNode)
                        : "[]";

                JsonNode sigsNode = root.path("signals");
                this.breakoutSignalsJson = (sigsNode.isArray() && sigsNode.size() > 0)
                        ? mapper.writeValueAsString(sigsNode)
                        : "[]";

                this.breakoutBtInitialCapital = root.path("initialCapital").asDouble(1000.0);
                this.breakoutBtAllocationPct = root.path("allocationPct").asDouble(1.0);

                JsonNode bt = root.path("backtest");
                if (!bt.isMissingNode() && !bt.isNull()) {
                    this.breakoutBtTotalBars = bt.path("totalBars").asInt(0);
                    this.breakoutBtTotalDays = bt.path("totalDays").asInt(0);

                    JsonNode btEq = bt.path("equityCurve");
                    this.breakoutBtEquityCurveJson = btEq.isArray() ? mapper.writeValueAsString(btEq) : "[]";

                    JsonNode btTrades = bt.path("trades");
                    this.breakoutBtTradesJson = btTrades.isArray() ? mapper.writeValueAsString(btTrades) : "[]";

                    List<SignalTradeDto> tList = new ArrayList<>();
                    if (btTrades.isArray()) {
                        for (JsonNode tn : btTrades) {
                            SignalTradeDto st = new SignalTradeDto();
                            st.setSignalType("BREAKOUT");
                            st.setDirection(tn.path("direction").asText(""));
                            st.setEntryDate(tn.path("openTime").asText("-"));
                            st.setExitDate(tn.path("closeTime").asText("-"));
                            st.setEntryPriceA(tn.path("entryPrice").asDouble(0.0));
                            st.setExitPriceA(tn.path("exitPrice").asDouble(0.0));
                            st.setPipsA(tn.path("pnlPips").asDouble(0.0));
                            double bPnl = tn.path("pnl").asDouble(0.0);
                            st.setPnl(bPnl);
                            st.setIsWin(tn.path("isWin").asBoolean(bPnl >= 0.0));
                            st.setExitReason(tn.path("exitReason").asText(""));
                            applyStandardBtTradeFields(st, tn);
                            tList.add(st);
                        }
                    }
                    this.breakoutBtTradesList = tList;

                    JsonNode mNode = bt.path("metrics");
                    SignalBacktestMetricsDto m = new SignalBacktestMetricsDto();
                    m.setTotalTrades(mNode.path("totalTrades").asInt(0));
                    m.setWinningTrades(mNode.path("winningTrades").asInt(0));
                    m.setLosingTrades(mNode.path("losingTrades").asInt(0));
                    m.setWinRate(mNode.path("winRate").asDouble(0.0));
                    m.setProfitFactor(mNode.path("profitFactor").asDouble(0.0));
                    m.setNetProfit(mNode.path("netProfit").asDouble(0.0));
                    m.setMaxDrawdown(mNode.path("maxDrawdownPct").asDouble(0.0));
                    applyStandardBtCapitalMetrics(m, mNode, this.breakoutBtInitialCapital);
                    this.breakoutBtMetrics = m;
                }
            }
        } catch (Exception e) {
            log.error("Error al analizar par BREAKOUT {}: {}", this.selectedBreakoutPair, e.getMessage(), e);
        }
    }

    public void optimizarBreakoutPair() {
        if (isReadOnly()) {
            return;
        }
        try {
            if (this.selectedBreakoutPair == null || this.selectedBreakoutPair.trim().isEmpty()) {
                this.selectedBreakoutPair = "EUR/USD";
            }
            Integer effAccId = this.selectedAccountId != null ? this.selectedAccountId
                    : (this.selectedUserBreakout != null ? this.selectedUserBreakout.getIdCuenta() : null);
            String encSym = java.net.URLEncoder.encode(this.selectedBreakoutPair, "UTF-8");
            String url = String.format(java.util.Locale.US,
                    "%s/api/v1/breakout/optimize/%s%s",
                    backendUrl,
                    encSym,
                    effAccId != null ? ("?idCuenta=" + effAccId) : ""
            );
            RestTemplate restTemplate = OPTIMIZER_REST_TEMPLATE;
            org.springframework.http.HttpHeaders headers = new org.springframework.http.HttpHeaders();
            headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);
            org.springframework.http.HttpEntity<String> entity = new org.springframework.http.HttpEntity<>("{}", headers);

            org.springframework.http.ResponseEntity<String> respEntity = restTemplate.postForEntity(url, entity, String.class);
            String resp = respEntity.getBody();

            if (resp != null && !resp.isEmpty()) {
                ObjectMapper mapper = SHARED_MAPPER;
                JsonNode root = mapper.readTree(resp);
                JsonNode opt = root.path("optimal");
                String rec = root.path("recommendation").asText("NEUTRAL");

                if (!opt.isMissingNode() && !opt.isNull()) {
                    if (opt.has("sesion")) this.breakoutSesion = opt.path("sesion").asText("NY");
                    if (opt.has("horaInicio")) this.breakoutHoraInicio = opt.path("horaInicio").asText("09:30");
                    if (opt.has("duracionRangoMin")) this.breakoutDuracionRangoMin = opt.path("duracionRangoMin").asInt(15);
                    if (opt.has("horaFin")) this.breakoutHoraFin = opt.path("horaFin").asText("12:00");
                    if (opt.has("minRr")) this.breakoutMinRr = opt.path("minRr").asDouble(1.0);
                    if (opt.has("usarEma200")) this.breakoutUsarEma200 = opt.path("usarEma200").asBoolean(true);
                    if (opt.has("modoEntrada")) this.breakoutModoEntrada = opt.path("modoEntrada").asText("OB_RETEST");

                    loadUserBreakoutList();
                    analyzeBreakoutPair();

                    JsonNode m = root.path("metrics");
                    double wr = m.path("winRate").asDouble(0.0);
                    double pf = m.path("profitFactor").asDouble(0.0);
                    double pnl = m.path("netProfit").asDouble(0.0);

                    String msgDetail = String.format(java.util.Locale.US,
                            "Sesión: %s (%s-%s) | R:R: %.1f:1 | WinRate: %.1f%% | PF: %.2f | PnL: $%.2f USD | Dictamen: %s",
                            this.breakoutSesion, this.breakoutHoraInicio, this.breakoutHoraFin,
                            this.breakoutMinRr, wr, pf, pnl, rec);

                    javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                            new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_INFO,
                                    "Auto-Calibración BREAKOUT Exitosa", msgDetail));
                    return;
                }
            }
            analyzeBreakoutPair();
        } catch (Exception e) {
            log.error("Error en optimizarBreakoutPair: {}", e.getMessage(), e);
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_ERROR,
                            "Error al Calibrar BREAKOUT", e.getMessage()));
        }
    }

    public void optimizarTodosBreakout() {
        if (isReadOnly()) return;
        try {
            Integer effAccId = this.selectedAccountId != null ? this.selectedAccountId
                    : (this.selectedUserBreakout != null ? this.selectedUserBreakout.getIdCuenta() : null);
            String url = backendUrl + "/api/v1/breakout/optimize-all" + (effAccId != null ? "?idCuenta=" + effAccId : "");
            RestTemplate restTemplate = OPTIMIZER_REST_TEMPLATE;
            org.springframework.http.HttpHeaders headers = new org.springframework.http.HttpHeaders();
            headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);
            org.springframework.http.HttpEntity<String> entity = new org.springframework.http.HttpEntity<>("{}", headers);

            org.springframework.http.ResponseEntity<String> respEntity = restTemplate.postForEntity(url, entity, String.class);
            String resp = respEntity.getBody();

            List<BreakoutOptimizerDto> list = new ArrayList<>();
            if (resp != null && !resp.isEmpty()) {
                ObjectMapper mapper = SHARED_MAPPER;
                JsonNode root = mapper.readTree(resp);
                JsonNode recs = root.path("recommendations");
                if (recs.isArray()) {
                    for (JsonNode rn : recs) {
                        BreakoutOptimizerDto item = new BreakoutOptimizerDto();
                        item.setSymbol(rn.path("symbol").asText());
                        item.setRecommendation(rn.path("recommendation").asText("NEUTRAL"));
                        item.setRecBadge(rn.path("recBadge").asText("badge-warning"));

                        JsonNode opt = rn.path("optimal");
                        if (!opt.isMissingNode() && !opt.isNull()) {
                            item.setSesion(opt.path("sesion").asText("NY"));
                            item.setHoraInicio(opt.path("horaInicio").asText("09:30"));
                            item.setDuracionRangoMin(opt.path("duracionRangoMin").asInt(15));
                            item.setHoraFin(opt.path("horaFin").asText("12:00"));
                            item.setMinRr(opt.path("minRr").asDouble(1.0));
                            item.setUsarEma200(opt.path("usarEma200").asBoolean(true));
                            item.setScore(opt.path("score").asDouble(0.0));
                        }

                        JsonNode m = rn.path("metrics");
                        if (!m.isMissingNode() && !m.isNull()) {
                            item.setWinRate(m.path("winRate").asDouble(0.0));
                            item.setProfitFactor(m.path("profitFactor").asDouble(0.0));
                            item.setNetProfit(m.path("netProfit").asDouble(0.0));
                            item.setMaxDrawdownPct(m.path("maxDrawdownPct").asDouble(0.0));
                            item.setTotalTrades(m.path("totalTrades").asInt(0));
                        }
                        list.add(item);
                    }
                }
            }
            this.breakoutOptimizerList = list;
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_INFO,
                            "Optimización de Universo BREAKOUT Finalizada",
                            "Se han evaluado y rankeado " + list.size() + " emisoras con recomendaciones institucionales."));
        } catch (Exception e) {
            log.error("Error en optimizarTodosBreakout: {}", e.getMessage(), e);
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_ERROR,
                            "Error al Optimizar Universo BREAKOUT", e.getMessage()));
        }
    }

    public void aplicarRecomendacionBreakout(BreakoutOptimizerDto opt) {
        if (opt == null || isReadOnly()) return;
        try {
            this.selectedBreakoutPair = opt.getSymbol();
            this.breakoutSesion = opt.getSesion();
            this.breakoutHoraInicio = opt.getHoraInicio();
            this.breakoutDuracionRangoMin = opt.getDuracionRangoMin();
            this.breakoutHoraFin = opt.getHoraFin();
            this.breakoutMinRr = opt.getMinRr();
            this.breakoutUsarEma200 = opt.getUsarEma200();

            guardarBreakout();
            analyzeBreakoutPair();

            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_INFO,
                            "Recomendación BREAKOUT Aplicada",
                            "Se configuró y guardó " + opt.getSymbol() + " con los parámetros óptimos recomendados."));
        } catch (Exception e) {
            log.error("Error al aplicar recomendación BREAKOUT: {}", e.getMessage(), e);
        }
    }

    public void guardarBreakout() {
        if (isReadOnly()) return;
        try {
            Integer userId = (securityBean != null && securityBean.getSelectedUserId() != null)
                    ? securityBean.getSelectedUserId()
                    : (securityBean != null ? securityBean.getIdUsuario() : 1);
            if (userId == null) userId = 1;

            Integer effAccId = this.selectedAccountId != null ? this.selectedAccountId
                    : (this.selectedUserBreakout != null ? this.selectedUserBreakout.getIdCuenta() : 1);

            RestTemplate restTemplate = SHARED_REST_TEMPLATE;
            org.springframework.http.HttpHeaders headers = new org.springframework.http.HttpHeaders();
            headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);

            java.util.Map<String, Object> payload = new java.util.HashMap<>();
            payload.put("idUsuario", userId);
            payload.put("idCuenta", effAccId);
            payload.put("symbol", this.selectedBreakoutPair);
            payload.put("Temporalidad", this.breakoutTimeframe);
            payload.put("periodo", this.breakoutDaysBack);
            payload.put("sesion", this.breakoutSesion);
            payload.put("horaInicio", this.breakoutHoraInicio);
            payload.put("duracionRangoMin", this.breakoutDuracionRangoMin);
            payload.put("horaFin", this.breakoutHoraFin);
            payload.put("minRr", this.breakoutMinRr);
            payload.put("maxRr", this.breakoutMaxRr);
            payload.put("operar", this.breakoutOperar);
            payload.put("accionCierre", this.breakoutAccionCierre);
            payload.put("tipoCierre", this.breakoutTipoCierre);
            payload.put("modoEntrada", getBreakoutModoEntrada());
            payload.put("usarBreakEven", this.breakoutUsarBreakEven);
            payload.put("usarTSL", this.breakoutUsarTSL);
            payload.put("usarEma200", this.breakoutUsarEma200);
            payload.put("usarImpulseMacd", this.breakoutUsarImpulseMacd);
            payload.put("cuerpoVelaMin", this.breakoutCuerpoVelaMin);
            payload.put("multiplicadorRiesgo", this.breakoutMultiplicadorRiesgo);

            String url = backendUrl + "/api/v1/user-breakout/guardar";
            org.springframework.http.HttpEntity<java.util.Map<String, Object>> req = new org.springframework.http.HttpEntity<>(payload, headers);
            restTemplate.postForEntity(url, req, String.class);

            this.breakoutExistsInDb = true;
            loadUserBreakoutList();
            analyzeBreakoutPair();

            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_INFO,
                            "Par BREAKOUT Guardado", "Configuración guardada exitosamente para " + this.selectedBreakoutPair));
        } catch (Exception e) {
            log.error("Error al guardar par BREAKOUT: {}", e.getMessage(), e);
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_ERROR,
                            "Error al Guardar Par BREAKOUT", e.getMessage()));
        }
    }

    public void borrarBreakout() {
        if (isReadOnly()) return;
        try {
            Integer userId = (securityBean != null && securityBean.getSelectedUserId() != null)
                    ? securityBean.getSelectedUserId()
                    : (securityBean != null ? securityBean.getIdUsuario() : 1);
            Integer effAccId = this.selectedAccountId != null ? this.selectedAccountId
                    : (this.selectedUserBreakout != null ? this.selectedUserBreakout.getIdCuenta() : 1);

            RestTemplate restTemplate = SHARED_REST_TEMPLATE;
            org.springframework.http.HttpHeaders headers = new org.springframework.http.HttpHeaders();
            headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);

            java.util.Map<String, Object> payload = new java.util.HashMap<>();
            payload.put("idUsuario", userId);
            payload.put("idCuenta", effAccId);
            payload.put("symbol", this.selectedBreakoutPair);
            if (this.currentBreakoutId != null) {
                payload.put("id", this.currentBreakoutId);
            }

            String url = backendUrl + "/api/v1/user-breakout/borrar";
            org.springframework.http.HttpEntity<java.util.Map<String, Object>> req = new org.springframework.http.HttpEntity<>(payload, headers);
            restTemplate.postForEntity(url, req, String.class);

            this.breakoutExistsInDb = false;
            this.currentBreakoutId = null;
            loadUserBreakoutList();
            if (this.userBreakoutList != null && !this.userBreakoutList.isEmpty()) {
                onSelectUserBreakout(this.userBreakoutList.get(0));
            } else {
                analyzeBreakoutPair();
            }

            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_INFO,
                            "Par BREAKOUT Eliminado", "Se removió " + this.selectedBreakoutPair + " de la estrategia BREAKOUT"));
        } catch (Exception e) {
            log.error("Error al borrar par BREAKOUT: {}", e.getMessage(), e);
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_ERROR,
                            "Error al Eliminar Par BREAKOUT", e.getMessage()));
        }
    }

    public void onBreakoutOperarToggle() {
        onBreakoutOperarToggle(this.selectedUserBreakout);
    }

    public void onBreakoutOperarToggle(UserRatioDto targetDto) {
        if (isReadOnly()) return;
        try {
            Integer userId = (securityBean != null && securityBean.getSelectedUserId() != null)
                    ? securityBean.getSelectedUserId()
                    : (securityBean != null ? securityBean.getIdUsuario() : 1);

            Integer effAccId = this.selectedAccountId;
            String symbol = this.selectedBreakoutPair;
            Boolean operar = this.breakoutOperar;
            Integer targetId = this.currentBreakoutId;

            if (targetDto != null) {
                targetId = targetDto.getId();
                if (targetDto.getIdCuenta() != null) effAccId = targetDto.getIdCuenta();
                if (targetDto.getNumerador() != null) symbol = targetDto.getNumerador();
                operar = Boolean.TRUE.equals(targetDto.getOperar());
                if (symbol != null && symbol.equalsIgnoreCase(this.selectedBreakoutPair)) {
                    this.breakoutOperar = operar;
                }
            }

            if (symbol == null || symbol.trim().isEmpty()) {
                log.warn("⚠️ No se puede actualizar operar en BREAKOUT: símbolo no especificado.");
                return;
            }

            RestTemplate restTemplate = SHARED_REST_TEMPLATE;
            org.springframework.http.HttpHeaders headers = new org.springframework.http.HttpHeaders();
            headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);

            java.util.Map<String, Object> payload = new java.util.HashMap<>();
            if (targetId != null) {
                payload.put("id", targetId);
            }
            payload.put("idUsuario", userId);
            payload.put("idCuenta", effAccId);
            payload.put("symbol", symbol);
            payload.put("operar", Boolean.TRUE.equals(operar));

            String url = backendUrl + "/api/v1/user-breakout/update-operar";
            org.springframework.http.HttpEntity<java.util.Map<String, Object>> req = new org.springframework.http.HttpEntity<>(payload, headers);
            restTemplate.postForEntity(url, req, String.class);

            loadUserBreakoutList();

            String estado = Boolean.TRUE.equals(operar) ? "ACTIVADA" : "DESACTIVADA";
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_INFO,
                            "Emisora " + estado, "La emisora " + symbol + " ha sido " + estado.toLowerCase() + " para generar órdenes en BREAKOUT."));
        } catch (Exception e) {
            log.error("Error actualizando operar en BREAKOUT: {}", e.getMessage(), e);
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_ERROR,
                            "Error al Guardar", "No se pudo actualizar el estado de la emisora: " + e.getMessage()));
        }
    }

    public void loadBreakoutActiveCycles() {
        try {
            if (this.selectedAccountId == null) return;
            String url = backendUrl + "/api/v1/trades/active-summary-breakout/" + this.selectedAccountId;
            String resp = SHARED_REST_TEMPLATE.getForObject(url, String.class);
            this.breakoutActiveCycleSummaryJson = (resp != null && !resp.trim().isEmpty() && !"null".equalsIgnoreCase(resp.trim()))
                    ? resp : "[]";
        } catch (Exception e) {
            log.warn("Error cargando posiciones activas de BREAKOUT: {}", e.getMessage());
            this.breakoutActiveCycleSummaryJson = "[]";
        }
    }

    private void dispatchStrategyManualClose(String endpointPath, String strategyLabel, String symbol, Integer idTrade, Runnable afterClose) {
        if (isReadOnly() || this.selectedAccountId == null) return;
        try {
            org.springframework.http.HttpHeaders headers = new org.springframework.http.HttpHeaders();
            headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);
            java.util.Map<String, Object> payload = new java.util.HashMap<>();
            if (idTrade != null && idTrade > 0) payload.put("idTrade", idTrade);
            if (symbol != null && !symbol.trim().isEmpty()) payload.put("symbol", symbol.trim());
            org.springframework.http.ResponseEntity<String> resp = OPTIMIZER_REST_TEMPLATE.postForEntity(
                    backendUrl + endpointPath + this.selectedAccountId,
                    new org.springframework.http.HttpEntity<>(payload, headers), String.class);
            String msg = "Cierre " + strategyLabel + " ejecutado";
            javax.faces.application.FacesMessage.Severity sev = javax.faces.application.FacesMessage.SEVERITY_INFO;
            if (resp != null && resp.getBody() != null) {
                JsonNode root = SHARED_MAPPER.readTree(resp.getBody());
                if (root.has("message")) msg = root.path("message").asText(msg);
                if ("error".equalsIgnoreCase(root.path("status").asText(""))) {
                    sev = javax.faces.application.FacesMessage.SEVERITY_ERROR;
                }
            }
            if (afterClose != null) afterClose.run();
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(sev, "Cierre " + strategyLabel, msg));
        } catch (Exception e) {
            log.error("Error cerrando posición {}: {}", strategyLabel, e.getMessage(), e);
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_ERROR,
                            "Error al Cerrar " + strategyLabel, e.getMessage()));
        }
    }

    public void cerrarPosicionBreakout(String symbol) {
        dispatchStrategyManualClose("/api/v1/trades/close-breakout/", "BREAKOUT", symbol, null, () -> {
            loadUserBreakoutList();
            loadBreakoutActiveCycles();
            analyzeBreakoutPair();
            loadBreakoutRealTradesMovimientos();
        });
    }

    public void cerrarPosicionBreakoutPorParam() {
        java.util.Map<String, String> params = javax.faces.context.FacesContext.getCurrentInstance().getExternalContext().getRequestParameterMap();
        String sym = params.get("closeSymbol");
        if (sym == null || sym.trim().isEmpty()) sym = params.get("symbol");
        String idStr = params.get("closeIdTrade");
        if (idStr == null || idStr.trim().isEmpty()) idStr = params.get("idTrade");
        Integer idTr = (idStr != null && !idStr.trim().isEmpty()) ? Integer.valueOf(idStr.trim()) : null;
        if ((sym == null || sym.trim().isEmpty()) && idTr == null) {
            log.warn("Bloqueado cierre individual BREAKOUT sin symbol ni idTrade para evitar cierre masivo.");
            return;
        }
        dispatchStrategyManualClose("/api/v1/trades/close-breakout/", "BREAKOUT", sym, idTr, () -> {
            loadUserBreakoutList();
            loadBreakoutActiveCycles();
            analyzeBreakoutPair();
            loadBreakoutRealTradesMovimientos();
        });
    }

    public void loadBreakoutRealTradesMovimientos() {
        try {
            if (this.selectedBreakoutPair == null || this.selectedBreakoutPair.trim().isEmpty()) {
                this.selectedBreakoutPair = "EUR/USD";
            }
            if (this.breakoutRealTradesStartDate == null) {
                this.breakoutRealTradesStartDate = new java.util.Date(System.currentTimeMillis() - 7L * 24 * 3600 * 1000);
            }
            if (this.breakoutRealTradesEndDate == null) {
                this.breakoutRealTradesEndDate = new java.util.Date();
            }
            String encSym = java.net.URLEncoder.encode(this.selectedBreakoutPair, "UTF-8");
            String encStrat = java.net.URLEncoder.encode("BREAKOUT", "UTF-8");
            java.text.SimpleDateFormat sdf = new java.text.SimpleDateFormat("yyyy-MM-dd");
            String startParam = (this.breakoutRealTradesStartDate != null) ? ("&startDate=" + sdf.format(this.breakoutRealTradesStartDate)) : "";
            String endParam = (this.breakoutRealTradesEndDate != null) ? ("&endDate=" + sdf.format(this.breakoutRealTradesEndDate)) : "";
            String accParam = (this.selectedAccountId != null) ? ("&idCuenta=" + this.selectedAccountId) : "";

            String url = String.format("%s/api/v1/trades/movimientos/%s?pairB=%s&strategy=%s%s%s%s",
                    backendUrl, encSym, encSym, encStrat, accParam, startParam, endParam);
            RestTemplate restTemplate = SHARED_REST_TEMPLATE;
            String resp = restTemplate.getForObject(url, String.class);
            if (resp != null && !resp.isEmpty()) {
                ObjectMapper mapper = SHARED_MAPPER;
                JsonNode root = mapper.readTree(resp);
                JsonNode sNode = root.path("summary");
                RealTradesSummaryDto sum = new RealTradesSummaryDto();
                sum.setTotalTrades(sNode.path("totalTrades").asInt(0));
                sum.setOpenTrades(sNode.path("openTrades").asInt(0));
                sum.setClosedTrades(sNode.path("closedTrades").asInt(0));
                sum.setWinningTrades(sNode.path("winningTrades").asInt(0));
                sum.setLosingTrades(sNode.path("losingTrades").asInt(0));
                sum.setWinRate(sNode.path("winRate").asDouble(0.0));
                sum.setProfitFactor(sNode.path("profitFactor").asDouble(0.0));
                sum.setTotalPnl(sNode.path("totalPnl").asDouble(0.0));
                sum.setTotalCommission(sNode.path("totalCommission").asDouble(0.0));
                sum.setNetProfit(sNode.path("netProfit").asDouble(0.0));
                sum.setTotalReturnPct(sNode.path("totalReturnPct").asDouble(0.0));
                sum.setInitialCapital(sNode.path("initialCapital").asDouble(1000.0));
                sum.setCurrentCapital(sNode.path("currentCapital").asDouble(1000.0));
                sum.setTotalMarginUsed(sNode.path("totalMarginUsed").asDouble(0.0));
                sum.setAccountName(sNode.path("accountName").asText(""));
                sum.setTotalCycles(sNode.path("totalCycles").asInt(0));
                sum.setStartDate(sNode.path("startDate").asText("-"));
                sum.setEndDate(sNode.path("endDate").asText("-"));
                sum.setTotalDays(sNode.path("totalDays").asInt(0));
                sum.setAvgCycleHours(sNode.path("avgCycleHours").asDouble(0.0));
                sum.setAvgCycleDays(sNode.path("avgCycleDays").asDouble(0.0));
                sum.setRatioTimeframe(sNode.path("ratioTimeframe").asText(this.breakoutTimeframe));
                sum.setRatioOperar(sNode.path("ratioOperar").asBoolean(this.breakoutOperar));
                this.breakoutRealTradesSummary = sum;

                JsonNode eqNode = root.path("equityCurve");
                this.breakoutRealTradesEquityCurveJson = eqNode.isArray() ? mapper.writeValueAsString(eqNode) : "[]";

                List<RealTradeItemDto> items = new ArrayList<>();
                JsonNode tArr = root.path("trades");
                this.breakoutRealTradesJson = (tArr != null && tArr.isArray()) ? mapper.writeValueAsString(tArr) : "[]";
                int realEntryCounter = 1;
                double totalRealSize = 0.0;
                double totalRealComm = 0.0;
                double totalRealNet = 0.0;
                if (tArr != null && tArr.isArray()) {
                    for (JsonNode tn : tArr) {
                        RealTradeItemDto item = new RealTradeItemDto();
                        int entryNo = realEntryCounter++;
                        item.setTradeNum(entryNo);
                        item.setCycleNum(tn.path("cycleNum").asInt(entryNo));
                        item.setIdTrade(tn.path("idTrade").asInt(0));
                        item.setTicketId(tn.path("ticketId").asText("-"));
                        item.setSymbol(tn.path("symbol").asText(this.selectedBreakoutPair));
                        item.setDirection(tn.path("direction").asText(""));
                        double sz = tn.path("size").asDouble(0.0);
                        item.setSize(sz);
                        totalRealSize += sz;
                        item.setEntryPrice(tn.path("entryPrice").asDouble(0.0));
                        item.setExitPrice(tn.path("exitPrice").asDouble(0.0));
                        item.setOpenTime(tn.path("openTime").asText("-"));
                        item.setCloseTime(tn.path("closeTime").asText("-"));
                        item.setPnl(tn.path("pnl").asDouble(0.0));
                        double nPnl = tn.path("netPnl").asDouble(0.0);
                        double comm = tn.path("commission").asDouble(0.0);
                        item.setNetPnl(nPnl);
                        item.setCommission(comm);
                        totalRealComm += comm;
                        totalRealNet += nPnl;
                        item.setStatus(tn.path("status").asText("CLOSED"));
                        item.setWin(tn.path("isWin").asBoolean(item.getNetPnl() >= 0));
                        items.add(item);
                    }
                    if (!items.isEmpty()) {
                        RealTradeItemDto totalRow = new RealTradeItemDto();
                        totalRow.setSubtotal(true);
                        totalRow.setTradeCount(items.size());
                        totalRow.setSize(totalRealSize);
                        totalRow.setCommission(totalRealComm);
                        totalRow.setNetPnl(totalRealNet);
                        totalRow.setPnl(totalRealNet + totalRealComm);
                        items.add(totalRow);
                    }
                }
                this.breakoutRealTradesList = items;
            }
        } catch (Exception e) {
            log.error("Error en loadBreakoutRealTradesMovimientos: {}", e.getMessage(), e);
        }
    }

    // =========================================================================
    // SECCIÓN ESTRATEGIA 5: SILVER BULLET (Sentinel ICT: Sweep + MSS + FVG)
    // =========================================================================
    private int activeSilverBulletTabIndex = 0;
    private String activeSilverBulletAccordionIndex = "0";
    private List<UserRatioDto> userSilverBulletList = new ArrayList<>();
    private UserRatioDto selectedUserSilverBullet;
    private boolean silverBulletExistsInDb = false;
    private Integer currentSilverBulletId = null;

    private String selectedSilverBulletPair = "NAS100";
    private String silverBulletTimeframe = "5min";
    private Integer silverBulletDaysBack = 60;
    private String silverBulletVentana = "ALL";
    private String silverBulletModoEntrada = "SILVER_BULLET";
    private Double silverBulletFvgMinPct = 0.0001;
    private Double silverBulletMinAdx = 15.0;
    private Double silverBulletMinRr = 1.5;
    private Double silverBulletMaxRr = 3.0;
    private boolean silverBulletUsarFiltroHtf = false;
    private boolean silverBulletOperar = false;
    private String silverBulletAccionCierre = "Continua";
    private String silverBulletTipoCierre = "Estructural";
    private boolean silverBulletUsarBreakEven = true;
    private boolean silverBulletUsarTSL = false;
    private Double silverBulletMultiplicadorRiesgo = 1.0;

    private String silverBulletHistoryJson = "[]";
    private String silverBulletWindowJson = "{}";
    private String silverBulletZoomJson = "{}";
    private String silverBulletActiveTradesJson = "[]";
    private String silverBulletSignalsJson = "[]";
    private ActiveCycleSummaryDto silverBulletActiveCycleSummary = new ActiveCycleSummaryDto();
    private String silverBulletActiveCycleSummaryJson = "{}";

    private String silverBulletRealTradesJson = "[]";
    private RealTradesSummaryDto silverBulletRealTradesSummary = new RealTradesSummaryDto();
    private String silverBulletRealTradesEquityCurveJson = "[]";
    private List<RealTradeItemDto> silverBulletRealTradesList = new ArrayList<>();
    private java.util.Date silverBulletRealTradesStartDate = new java.util.Date(System.currentTimeMillis() - 7L * 24 * 3600 * 1000);
    private java.util.Date silverBulletRealTradesEndDate = new java.util.Date();

    private String silverBulletBtTradesJson = "[]";
    private String silverBulletBtEquityCurveJson = "[]";
    private List<SignalTradeDto> silverBulletBtTradesList = new ArrayList<>();
    private SignalBacktestMetricsDto silverBulletBtMetrics = new SignalBacktestMetricsDto();
    private Integer silverBulletBtTotalBars = 0;
    private Integer silverBulletBtTotalDays = 0;
    private Double silverBulletBtInitialCapital = 1000.0;
    private Double silverBulletBtAllocationPct = 1.0;
    private List<SilverBulletOptimizerDto> silverBulletOptimizerList = new ArrayList<>();

    public int getActiveSilverBulletTabIndex() { return activeSilverBulletTabIndex; }
    public void setActiveSilverBulletTabIndex(int activeSilverBulletTabIndex) { this.activeSilverBulletTabIndex = activeSilverBulletTabIndex; }
    public String getActiveSilverBulletAccordionIndex() { return activeSilverBulletAccordionIndex; }
    public void setActiveSilverBulletAccordionIndex(String activeSilverBulletAccordionIndex) { this.activeSilverBulletAccordionIndex = activeSilverBulletAccordionIndex; }

    public void onSilverBulletTabChange(org.primefaces.event.TabChangeEvent event) {
        if (event != null && event.getComponent() instanceof org.primefaces.component.tabview.TabView) {
            org.primefaces.component.tabview.TabView tv = (org.primefaces.component.tabview.TabView) event.getComponent();
            this.activeSilverBulletTabIndex = tv.getActiveIndex();
            if (this.activeSilverBulletTabIndex == 3) {
                loadSilverBulletRealTradesMovimientos();
            }
        }
    }

    public void onSilverBulletAccordionTabChange(org.primefaces.event.TabChangeEvent event) {
        if (event != null && event.getComponent() instanceof org.primefaces.component.accordionpanel.AccordionPanel) {
            org.primefaces.component.accordionpanel.AccordionPanel ap = (org.primefaces.component.accordionpanel.AccordionPanel) event.getComponent();
            this.activeSilverBulletAccordionIndex = ap.getActiveIndex();
            if ("2".equals(this.activeSilverBulletAccordionIndex)) {
                loadSilverBulletActiveCycles();
            }
        }
    }

    public List<UserRatioDto> getUserSilverBulletList() { return userSilverBulletList; }
    public void setUserSilverBulletList(List<UserRatioDto> userSilverBulletList) { this.userSilverBulletList = userSilverBulletList; }
    public UserRatioDto getSelectedUserSilverBullet() { return selectedUserSilverBullet; }
    public void setSelectedUserSilverBullet(UserRatioDto selectedUserSilverBullet) { this.selectedUserSilverBullet = selectedUserSilverBullet; }
    public boolean isSilverBulletExistsInDb() { return silverBulletExistsInDb; }
    public Integer getCurrentSilverBulletId() { return currentSilverBulletId; }

    public String getSelectedSilverBulletPair() { return selectedSilverBulletPair != null ? selectedSilverBulletPair : "NAS100"; }
    public void setSelectedSilverBulletPair(String selectedSilverBulletPair) { this.selectedSilverBulletPair = selectedSilverBulletPair; }
    public String getSilverBulletTimeframe() { return silverBulletTimeframe != null ? silverBulletTimeframe : "5min"; }
    public void setSilverBulletTimeframe(String silverBulletTimeframe) { this.silverBulletTimeframe = silverBulletTimeframe; }
    public Integer getSilverBulletDaysBack() { return silverBulletDaysBack != null ? silverBulletDaysBack : 60; }
    public void setSilverBulletDaysBack(Integer silverBulletDaysBack) { this.silverBulletDaysBack = silverBulletDaysBack; }
    public String getSilverBulletVentana() { return silverBulletVentana != null ? silverBulletVentana : "ALL"; }
    public void setSilverBulletVentana(String silverBulletVentana) { this.silverBulletVentana = silverBulletVentana; }
    public String getSilverBulletModoEntrada() { return silverBulletModoEntrada != null ? silverBulletModoEntrada : "SILVER_BULLET"; }
    public void setSilverBulletModoEntrada(String v) { this.silverBulletModoEntrada = (v != null && !v.isEmpty()) ? v : "SILVER_BULLET"; }
    public String getSilverBulletVentanaLabel() {
        String v = getSilverBulletVentana().toUpperCase();
        if ("LONDON_OPEN".equals(v)) return "London Open (03:00-04:00 NY)";
        if ("NY_OPENING".equals(v)) return "NY Opening (08:30-09:30 NY)";
        if ("NY_AM".equals(v)) return "NY AM (10:00-11:00 NY)";
        if ("NY_PM".equals(v)) return "NY PM (14:00-15:00 NY)";
        return "Todas las Ventanas ICT";
    }
    public Double getSilverBulletFvgMinPct() { return silverBulletFvgMinPct != null ? silverBulletFvgMinPct : 0.0001; }
    public void setSilverBulletFvgMinPct(Double silverBulletFvgMinPct) { this.silverBulletFvgMinPct = silverBulletFvgMinPct; }
    public Double getSilverBulletMinAdx() { return silverBulletMinAdx != null ? silverBulletMinAdx : 15.0; }
    public void setSilverBulletMinAdx(Double silverBulletMinAdx) { this.silverBulletMinAdx = silverBulletMinAdx; }
    public Double getSilverBulletMinRr() { return silverBulletMinRr != null ? silverBulletMinRr : 1.5; }
    public void setSilverBulletMinRr(Double silverBulletMinRr) { this.silverBulletMinRr = silverBulletMinRr; }
    public Double getSilverBulletMaxRr() { return silverBulletMaxRr != null ? silverBulletMaxRr : 3.0; }
    public void setSilverBulletMaxRr(Double silverBulletMaxRr) { this.silverBulletMaxRr = silverBulletMaxRr; }
    public boolean isSilverBulletUsarFiltroHtf() { return silverBulletUsarFiltroHtf; }
    public void setSilverBulletUsarFiltroHtf(boolean silverBulletUsarFiltroHtf) { this.silverBulletUsarFiltroHtf = silverBulletUsarFiltroHtf; }
    public boolean isSilverBulletOperar() { return silverBulletOperar; }
    public void setSilverBulletOperar(boolean silverBulletOperar) { this.silverBulletOperar = silverBulletOperar; }
    public String getSilverBulletAccionCierre() { return silverBulletAccionCierre; }
    public void setSilverBulletAccionCierre(String silverBulletAccionCierre) { this.silverBulletAccionCierre = silverBulletAccionCierre; }
    public String getSilverBulletTipoCierre() { return silverBulletTipoCierre; }
    public void setSilverBulletTipoCierre(String silverBulletTipoCierre) { this.silverBulletTipoCierre = silverBulletTipoCierre; }
    public boolean isSilverBulletUsarBreakEven() { return silverBulletUsarBreakEven; }
    public void setSilverBulletUsarBreakEven(boolean silverBulletUsarBreakEven) { this.silverBulletUsarBreakEven = silverBulletUsarBreakEven; }
    public boolean isSilverBulletUsarTSL() { return silverBulletUsarTSL; }
    public void setSilverBulletUsarTSL(boolean silverBulletUsarTSL) { this.silverBulletUsarTSL = silverBulletUsarTSL; }
    public Double getSilverBulletMultiplicadorRiesgo() { return silverBulletMultiplicadorRiesgo != null ? silverBulletMultiplicadorRiesgo : 1.0; }
    public void setSilverBulletMultiplicadorRiesgo(Double silverBulletMultiplicadorRiesgo) { this.silverBulletMultiplicadorRiesgo = silverBulletMultiplicadorRiesgo; }

    public String getSilverBulletHistoryJson() { return silverBulletHistoryJson; }
    public String getSilverBulletWindowJson() { return silverBulletWindowJson; }
    public String getSilverBulletZoomJson() { return silverBulletZoomJson; }
    public String getSilverBulletActiveTradesJson() { return silverBulletActiveTradesJson; }
    public String getSilverBulletSignalsJson() { return silverBulletSignalsJson; }
    public ActiveCycleSummaryDto getSilverBulletActiveCycleSummary() { return silverBulletActiveCycleSummary; }
    public String getSilverBulletActiveCycleSummaryJson() { return silverBulletActiveCycleSummaryJson; }
    public String getSilverBulletRealTradesJson() { return silverBulletRealTradesJson; }
    public RealTradesSummaryDto getSilverBulletRealTradesSummary() { return silverBulletRealTradesSummary; }
    public String getSilverBulletRealTradesEquityCurveJson() { return silverBulletRealTradesEquityCurveJson; }
    public List<RealTradeItemDto> getSilverBulletRealTradesList() { return silverBulletRealTradesList; }
    public java.util.Date getSilverBulletRealTradesStartDate() { return silverBulletRealTradesStartDate; }
    public void setSilverBulletRealTradesStartDate(java.util.Date d) { this.silverBulletRealTradesStartDate = d; }
    public java.util.Date getSilverBulletRealTradesEndDate() { return silverBulletRealTradesEndDate; }
    public void setSilverBulletRealTradesEndDate(java.util.Date d) { this.silverBulletRealTradesEndDate = d; }
    public String getSilverBulletBtTradesJson() { return silverBulletBtTradesJson; }
    public String getSilverBulletBtEquityCurveJson() { return silverBulletBtEquityCurveJson; }
    public List<SignalTradeDto> getSilverBulletBtTradesList() { return silverBulletBtTradesList; }
    public SignalBacktestMetricsDto getSilverBulletBtMetrics() { return silverBulletBtMetrics; }
    public Integer getSilverBulletBtTotalBars() { return silverBulletBtTotalBars; }
    public Integer getSilverBulletBtTotalDays() { return silverBulletBtTotalDays; }
    public Double getSilverBulletBtInitialCapital() { return silverBulletBtInitialCapital; }
    public Double getSilverBulletBtAllocationPct() { return silverBulletBtAllocationPct; }
    public List<SilverBulletOptimizerDto> getSilverBulletOptimizerList() { return silverBulletOptimizerList; }

    public String getSilverBulletCalibrationTabTitle() {
        return (this.currentSilverBulletId != null && this.currentSilverBulletId > 0)
                ? ("2. Calibración " + this.currentSilverBulletId + " (" + getSelectedSilverBulletPair() + ")")
                : ("2. Calibración (" + getSelectedSilverBulletPair() + ")");
    }

    public void initSilverBulletState() {
        try {
            loadUserSilverBulletList();
            loadSilverBulletActiveCycles();
            if (this.userSilverBulletList != null && !this.userSilverBulletList.isEmpty()) {
                onSelectUserSilverBullet(this.userSilverBulletList.get(0));
            } else {
                this.silverBulletExistsInDb = false;
                this.currentSilverBulletId = null;
                analyzeSilverBulletPair();
            }
        } catch (Exception e) {
            log.warn("Error inicializando estado SILVER BULLET: {}", e.getMessage());
        }
    }

    public void loadUserSilverBulletList() {
        try {
            Integer userId = getEffectiveUserId();
            String url = backendUrl + "/api/v1/user-silverbullet/" + userId;
            if (this.selectedAccountId != null) {
                url += "?idCuenta=" + this.selectedAccountId;
            }
            String resp = SHARED_REST_TEMPLATE.getForObject(url, String.class);
            List<UserRatioDto> list = new ArrayList<>();
            if (resp != null && !resp.isEmpty()) {
                JsonNode root = SHARED_MAPPER.readTree(resp);
                if (root.isArray()) {
                    for (JsonNode n : root) {
                        UserRatioDto dto = new UserRatioDto();
                        dto.setId(n.path("id").asInt());
                        dto.setIdUsuario(n.path("idUsuario").asInt(userId));
                        dto.setIdCuenta(n.path("idCuenta").asInt(this.selectedAccountId != null ? this.selectedAccountId : 1));
                        dto.setNumerador(n.path("symbol").asText("NAS100"));
                        dto.setDenominador("");
                        dto.setTemporalidad(n.path("Temporalidad").asText("5min"));
                        dto.setPeriodo(n.path("periodo").asInt(60));
                        dto.setVentana(n.path("ventana").asText("ALL"));
                        dto.setModoEntrada(n.path("modoEntrada").asText("SILVER_BULLET"));
                        dto.setFvgMinPct(n.path("fvgMinPct").asDouble(0.0001));
                        dto.setMinAdx(n.path("minAdx").asDouble(15.0));
                        dto.setMinRr(n.path("minRr").asDouble(1.5));
                        dto.setMaxRr(n.path("maxRr").asDouble(3.0));
                        dto.setUsarFiltroHtf(n.path("usarFiltroHtf").asBoolean(false));
                        dto.setOperar(n.path("operar").asBoolean(false));
                        dto.setAccionCierre(n.path("accionCierre").asText("Continua"));
                        dto.setTipoCierre(n.path("tipoCierre").asText("Estructural"));
                        dto.setUsarBreakEven(n.path("usarBreakEven").asBoolean(true));
                        dto.setUsarTSL(n.path("usarTSL").asBoolean(false));
                        dto.setMultiplicadorRiesgo(n.path("multiplicadorRiesgo").asDouble(1.0));
                        dto.setOrigen(n.path("origen").asText("MANUAL"));
                        dto.setEstadoRecomendacion(n.path("estadoRecomendacion").asText("MANUAL"));
                        dto.setHasOpenTrades(n.path("hasOpenTrades").asBoolean(false));
                        dto.setPnlPct(n.path("pnlPct").asDouble(0.0));
                        dto.setTotalWeekMargin(n.path("totalWeekMargin").asDouble(0.0));
                        dto.setCompatible(n.path("compatible").asBoolean(true));
                        dto.setInsufficientCapital(n.path("insufficientCapital").asBoolean(false));
                        dto.setInsufficientCapitalReason(n.path("insufficientCapitalReason").asText(""));
                        dto.setLossUsdAlert(n.path("lossUsdAlert").asBoolean(false));
                        dto.setLossUsdLimit(n.path("lossUsdLimit").asDouble(0.0));
                        dto.setPorcentajePerdida(n.path("porcentajePerdida").asDouble(1.5));
                        dto.setPriorityRank(n.path("priorityRank").asInt(999999));
                        dto.setIncompatibleReason(n.path("incompatibleReason").asText(""));
                        dto.setNetProfit(n.path("netProfit").asDouble(0.0));
                        dto.setOpenPnl(n.path("openPnl").asDouble(0.0));
                        dto.setClosedTrades(n.path("closedTrades").asInt(0));
                        dto.setOpenTrades(n.path("openTrades").asInt(0));
                        dto.setWinningTrades(n.path("winningTrades").asInt(0));
                        dto.setWinRate(n.path("winRate").asDouble(0.0));
                        list.add(dto);
                    }
                }
            }
            sortSec1ByPlaDescThenAlpha(list);
            this.userSilverBulletList = list;
        } catch (Exception e) {
            log.error("Error cargando userSILVERBULLET: {}", e.getMessage(), e);
            this.userSilverBulletList = new ArrayList<>();
        }
    }

    public void onSilverBulletRowSelect(org.primefaces.event.SelectEvent<UserRatioDto> event) {
        if (event != null && event.getObject() != null) {
            onSelectUserSilverBullet(event.getObject());
        }
    }

    public void onSelectUserSilverBullet(UserRatioDto dto) {
        if (dto == null) return;
        this.selectedUserSilverBullet = dto;
        this.silverBulletExistsInDb = true;
        this.currentSilverBulletId = dto.getId();
        this.selectedSilverBulletPair = dto.getNumerador();
        this.silverBulletTimeframe = dto.getTemporalidad() != null ? dto.getTemporalidad() : "5min";
        this.silverBulletDaysBack = dto.getPeriodo() != null ? dto.getPeriodo() : 60;
        this.silverBulletVentana = dto.getVentana() != null ? dto.getVentana() : "ALL";
        this.silverBulletModoEntrada = dto.getModoEntrada() != null ? dto.getModoEntrada() : "SILVER_BULLET";
        this.silverBulletFvgMinPct = dto.getFvgMinPct() != null ? dto.getFvgMinPct() : 0.0001;
        this.silverBulletMinAdx = dto.getMinAdx() != null ? dto.getMinAdx() : 15.0;
        this.silverBulletMinRr = dto.getMinRr() != null ? dto.getMinRr() : 1.5;
        this.silverBulletMaxRr = dto.getMaxRr() != null ? dto.getMaxRr() : 3.0;
        this.silverBulletUsarFiltroHtf = Boolean.TRUE.equals(dto.getUsarFiltroHtf());
        this.silverBulletOperar = Boolean.TRUE.equals(dto.getOperar());
        this.silverBulletAccionCierre = dto.getAccionCierre() != null ? dto.getAccionCierre() : "Continua";
        this.silverBulletTipoCierre = dto.getTipoCierre() != null ? dto.getTipoCierre() : "Estructural";
        this.silverBulletUsarBreakEven = dto.getUsarBreakEven() != null ? dto.getUsarBreakEven() : true;
        this.silverBulletUsarTSL = dto.getUsarTSL() != null ? dto.getUsarTSL() : false;
        this.silverBulletMultiplicadorRiesgo = dto.getMultiplicadorRiesgo() != null ? dto.getMultiplicadorRiesgo() : 1.0;
        this.activeSilverBulletAccordionIndex = "1";
        analyzeSilverBulletPair();
        loadSilverBulletRealTradesMovimientos();
    }

    public void onSilverBulletSymbolChange() {
        try {
            Integer userId = getEffectiveUserId();
            Integer effAccId = this.selectedAccountId != null ? this.selectedAccountId : 1;
            String encSym = java.net.URLEncoder.encode(getSelectedSilverBulletPair(), "UTF-8");
            String url = backendUrl + "/api/v1/user-silverbullet/buscar?idUsuario=" + userId + "&idCuenta=" + effAccId + "&symbol=" + encSym;
            String resp = SHARED_REST_TEMPLATE.getForObject(url, String.class);
            if (resp != null && !resp.isEmpty() && !"null".equalsIgnoreCase(resp.trim())) {
                JsonNode n = SHARED_MAPPER.readTree(resp);
                this.silverBulletExistsInDb = true;
                this.currentSilverBulletId = n.has("id") ? n.path("id").asInt() : null;
                this.silverBulletTimeframe = n.path("Temporalidad").asText("5min");
                this.silverBulletDaysBack = n.path("periodo").asInt(60);
                this.silverBulletVentana = n.path("ventana").asText("ALL");
                this.silverBulletFvgMinPct = n.path("fvgMinPct").asDouble(0.0001);
                this.silverBulletMinAdx = n.path("minAdx").asDouble(15.0);
                this.silverBulletMinRr = n.path("minRr").asDouble(1.5);
                this.silverBulletMaxRr = n.path("maxRr").asDouble(3.0);
                this.silverBulletUsarFiltroHtf = n.path("usarFiltroHtf").asBoolean(false);
                this.silverBulletOperar = n.path("operar").asBoolean(false);
                this.silverBulletUsarBreakEven = n.path("usarBreakEven").asBoolean(true);
                this.silverBulletUsarTSL = n.path("usarTSL").asBoolean(false);
                this.silverBulletMultiplicadorRiesgo = n.path("multiplicadorRiesgo").asDouble(1.0);
            } else {
                this.silverBulletExistsInDb = false;
                this.currentSilverBulletId = null;
            }
        } catch (Exception e) {
            log.warn("Error en onSilverBulletSymbolChange: {}", e.getMessage());
            this.silverBulletExistsInDb = false;
            this.currentSilverBulletId = null;
        }
        analyzeSilverBulletPair();
        loadSilverBulletRealTradesMovimientos();
    }

    private String buildSilverBulletAnalysisUrl(boolean liveOnly) throws Exception {
        Integer effAccId = this.selectedAccountId != null ? this.selectedAccountId
                : (this.selectedUserSilverBullet != null ? this.selectedUserSilverBullet.getIdCuenta() : null);
        String encSym = java.net.URLEncoder.encode(getSelectedSilverBulletPair(), "UTF-8");
        StringBuilder sb = new StringBuilder(String.format(java.util.Locale.US,
                "%s/api/v1/silverbullet/analysis/%s?timeframe=%s&days=%d%s%s%s",
                backendUrl, encSym, getSilverBulletTimeframe(), getSilverBulletDaysBack(),
                liveOnly ? "&live_only=true" : "",
                effAccId != null ? ("&idCuenta=" + effAccId) : "",
                "&multiplicadorRiesgo=" + getSilverBulletMultiplicadorRiesgo()));
        sb.append("&ventana=").append(getSilverBulletVentana().trim());
        sb.append("&fvgMinPct=").append(String.format(java.util.Locale.US, "%.6f", getSilverBulletFvgMinPct()));
        sb.append("&minAdx=").append(String.format(java.util.Locale.US, "%.1f", getSilverBulletMinAdx()));
        sb.append("&minRr=").append(String.format(java.util.Locale.US, "%.2f", getSilverBulletMinRr()));
        sb.append("&maxRr=").append(String.format(java.util.Locale.US, "%.2f", getSilverBulletMaxRr()));
        sb.append("&usarFiltroHtf=").append(this.silverBulletUsarFiltroHtf);
        sb.append("&usarBreakEven=").append(this.silverBulletUsarBreakEven);
        return sb.toString();
    }

    public void pollSilverBulletLive() {
        if (!"SILVERBULLET".equalsIgnoreCase(this.activeStrategy)) return;
        try {
            String resp = SHARED_REST_TEMPLATE.getForObject(buildSilverBulletAnalysisUrl(true), String.class);
            if (resp != null && !resp.isEmpty()) {
                JsonNode root = SHARED_MAPPER.readTree(resp);
                JsonNode hist = root.path("history");
                if (hist.isArray()) this.silverBulletHistoryJson = SHARED_MAPPER.writeValueAsString(hist);
                JsonNode cw = root.path("currentWindow");
                this.silverBulletWindowJson = (cw != null && !cw.isMissingNode() && !cw.isNull()) ? SHARED_MAPPER.writeValueAsString(cw) : "{}";
                JsonNode sz = root.path("sessionZoom");
                this.silverBulletZoomJson = (sz != null && !sz.isMissingNode() && !sz.isNull()) ? SHARED_MAPPER.writeValueAsString(sz) : "{}";
                JsonNode at = root.path("activeTrades");
                this.silverBulletActiveTradesJson = (at.isArray() && at.size() > 0) ? SHARED_MAPPER.writeValueAsString(at) : "[]";
                JsonNode sg = root.path("signals");
                this.silverBulletSignalsJson = (sg.isArray() && sg.size() > 0) ? SHARED_MAPPER.writeValueAsString(sg) : "[]";
            }
            loadSilverBulletActiveCycles();
        } catch (Exception e) {
            log.error("Error en pollSilverBulletLive: {}", e.getMessage());
        }
    }

    public void analyzeSilverBulletPair() {
        try {
            String resp = SHARED_REST_TEMPLATE.getForObject(buildSilverBulletAnalysisUrl(false), String.class);
            if (resp != null && !resp.isEmpty()) {
                JsonNode root = SHARED_MAPPER.readTree(resp);
                JsonNode hist = root.path("history");
                this.silverBulletHistoryJson = hist.isArray() ? SHARED_MAPPER.writeValueAsString(hist) : "[]";
                JsonNode cw = root.path("currentWindow");
                this.silverBulletWindowJson = (cw != null && !cw.isMissingNode() && !cw.isNull()) ? SHARED_MAPPER.writeValueAsString(cw) : "{}";
                JsonNode sz = root.path("sessionZoom");
                this.silverBulletZoomJson = (sz != null && !sz.isMissingNode() && !sz.isNull()) ? SHARED_MAPPER.writeValueAsString(sz) : "{}";
                JsonNode at = root.path("activeTrades");
                this.silverBulletActiveTradesJson = (at.isArray() && at.size() > 0) ? SHARED_MAPPER.writeValueAsString(at) : "[]";
                JsonNode sg = root.path("signals");
                this.silverBulletSignalsJson = (sg.isArray() && sg.size() > 0) ? SHARED_MAPPER.writeValueAsString(sg) : "[]";
                this.silverBulletBtInitialCapital = root.path("initialCapital").asDouble(1000.0);
                this.silverBulletBtAllocationPct = root.path("allocationPct").asDouble(1.0);

                JsonNode bt = root.path("backtest");
                if (!bt.isMissingNode() && !bt.isNull()) {
                    this.silverBulletBtTotalBars = bt.path("totalBars").asInt(0);
                    this.silverBulletBtTotalDays = bt.path("totalDays").asInt(0);
                    JsonNode eq = bt.path("equityCurve");
                    this.silverBulletBtEquityCurveJson = eq.isArray() ? SHARED_MAPPER.writeValueAsString(eq) : "[]";
                    JsonNode trs = bt.path("trades");
                    this.silverBulletBtTradesJson = trs.isArray() ? SHARED_MAPPER.writeValueAsString(trs) : "[]";

                    List<SignalTradeDto> tList = new ArrayList<>();
                    if (trs.isArray()) {
                        for (JsonNode tn : trs) {
                            SignalTradeDto st = new SignalTradeDto();
                            st.setSignalType("SILVERBULLET");
                            st.setDirection(tn.path("direction").asText("LARGO"));
                            st.setEntryDate(tn.path("entryDate").asText(""));
                            st.setExitDate(tn.path("exitDate").asText(""));
                            st.setEntryPriceA(tn.path("entryPrice").asDouble(0.0));
                            st.setExitPriceA(tn.path("exitPrice").asDouble(0.0));
                            st.setPipsA(tn.path("pips").asDouble(0.0));
                            double tradePnl = tn.path("pnl").asDouble(0.0);
                            st.setPnl(tradePnl);
                            st.setIsWin(tradePnl >= 0.0);
                            st.setExitReason(tn.path("exitReason").asText(""));
                            applyStandardBtTradeFields(st, tn);
                            tList.add(st);
                        }
                    }
                    this.silverBulletBtTradesList = tList;

                    JsonNode m = bt.path("metrics");
                    SignalBacktestMetricsDto bm = new SignalBacktestMetricsDto();
                    bm.setTotalTrades(m.path("totalTrades").asInt(0));
                    bm.setWinningTrades(m.path("winningTrades").asInt(0));
                    bm.setLosingTrades(m.path("losingTrades").asInt(0));
                    bm.setWinRate(m.path("winRate").asDouble(0.0));
                    bm.setProfitFactor(m.path("profitFactor").asDouble(0.0));
                    bm.setNetProfit(m.path("netProfit").asDouble(0.0));
                    bm.setMaxDrawdown(m.path("maxDrawdownPct").asDouble(0.0));
                    applyStandardBtCapitalMetrics(bm, m, null);
                    this.silverBulletBtMetrics = bm;
                }
            }
        } catch (Exception e) {
            log.error("Error analizando SILVER BULLET {}: {}", this.selectedSilverBulletPair, e.getMessage());
            this.silverBulletHistoryJson = "[]";
            this.silverBulletWindowJson = "{}";
            this.silverBulletSignalsJson = "[]";
        }
    }

    public void optimizarSilverBulletPair() {
        if (isReadOnly()) return;
        try {
            Integer effAccId = this.selectedAccountId != null ? this.selectedAccountId : 1;
            String encSym = java.net.URLEncoder.encode(getSelectedSilverBulletPair(), "UTF-8");
            String url = backendUrl + "/api/v1/silverbullet/optimize/" + encSym + "?idCuenta=" + effAccId + "&days=" + getSilverBulletDaysBack();
            org.springframework.http.HttpHeaders headers = new org.springframework.http.HttpHeaders();
            headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);
            org.springframework.http.ResponseEntity<String> resp = OPTIMIZER_REST_TEMPLATE.postForEntity(url, new org.springframework.http.HttpEntity<>("{}", headers), String.class);
            if (resp.getBody() != null) {
                JsonNode root = SHARED_MAPPER.readTree(resp.getBody());
                JsonNode opt = root.path("optimal");
                JsonNode m = root.path("metrics");
                String rec = root.path("recommendation").asText("NEUTRAL");
                if (!opt.isMissingNode() && !opt.isNull()) {
                    if (opt.has("ventana")) this.silverBulletVentana = opt.path("ventana").asText("ALL");
                    if (opt.has("fvgMinPct")) this.silverBulletFvgMinPct = opt.path("fvgMinPct").asDouble(0.0001);
                    if (opt.has("minAdx")) this.silverBulletMinAdx = opt.path("minAdx").asDouble(15.0);
                    if (opt.has("minRr")) this.silverBulletMinRr = opt.path("minRr").asDouble(1.5);
                    if (opt.has("usarFiltroHtf")) this.silverBulletUsarFiltroHtf = opt.path("usarFiltroHtf").asBoolean(false);
                    analyzeSilverBulletPair();
                    String detail = String.format(java.util.Locale.US,
                            "Ventana: %s | ADX ≥ %.0f | R:R %.1f:1 | WinRate: %.1f%% | PF: %.2f | PnL: $%.2f | %s",
                            this.silverBulletVentana, this.silverBulletMinAdx, this.silverBulletMinRr,
                            m.path("winRate").asDouble(0.0), m.path("profitFactor").asDouble(0.0), m.path("netProfit").asDouble(0.0), rec);
                    javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                            new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_INFO,
                                    "Auto-Calibración SILVER BULLET Exitosa", detail));
                }
            }
        } catch (Exception e) {
            log.error("Error calibrando SILVER BULLET: {}", e.getMessage(), e);
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_ERROR,
                            "Error al Calibrar SILVER BULLET", e.getMessage()));
        }
    }

    public void optimizarTodosSilverBullet() {
        if (isReadOnly()) return;
        try {
            Integer effAccId = this.selectedAccountId != null ? this.selectedAccountId : 1;
            String url = backendUrl + "/api/v1/silverbullet/optimize-all?idCuenta=" + effAccId + "&days=60";
            org.springframework.http.HttpHeaders headers = new org.springframework.http.HttpHeaders();
            headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);
            org.springframework.http.ResponseEntity<String> resp = OPTIMIZER_REST_TEMPLATE.postForEntity(url, new org.springframework.http.HttpEntity<>("{}", headers), String.class);
            List<SilverBulletOptimizerDto> list = new ArrayList<>();
            if (resp.getBody() != null) {
                JsonNode root = SHARED_MAPPER.readTree(resp.getBody());
                JsonNode recs = root.path("recommendations");
                if (recs.isArray()) {
                    for (JsonNode n : recs) {
                        SilverBulletOptimizerDto dto = new SilverBulletOptimizerDto();
                        dto.setSymbol(n.path("symbol").asText(""));
                        dto.setRecommendation(n.path("recommendation").asText("NEUTRAL"));
                        dto.setVentana(n.path("ventana").asText("ALL"));
                        dto.setFvgMinPct(n.path("fvgMinPct").asDouble(0.0001));
                        dto.setMinAdx(n.path("minAdx").asDouble(15.0));
                        dto.setMinRr(n.path("minRr").asDouble(1.5));
                        dto.setUsarFiltroHtf(n.path("usarFiltroHtf").asBoolean(false));
                        dto.setWinRate(n.path("winRate").asDouble(0.0));
                        dto.setProfitFactor(n.path("profitFactor").asDouble(0.0));
                        dto.setNetProfit(n.path("netProfit").asDouble(0.0));
                        dto.setMaxDrawdownPct(n.path("maxDrawdownPct").asDouble(0.0));
                        dto.setTotalTrades(n.path("totalTrades").asInt(0));
                        dto.setScore(n.path("score").asDouble(0.0));
                        list.add(dto);
                    }
                }
            }
            this.silverBulletOptimizerList = list;
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_INFO,
                            "Optimización SILVER BULLET Finalizada", "Se analizaron " + list.size() + " emisoras ICT."));
        } catch (Exception e) {
            log.error("Error optimizando universo SILVER BULLET: {}", e.getMessage(), e);
        }
    }

    public void aplicarRecomendacionSilverBullet(SilverBulletOptimizerDto opt) {
        if (opt == null || isReadOnly()) return;
        this.selectedSilverBulletPair = opt.getSymbol();
        this.silverBulletVentana = opt.getVentana();
        this.silverBulletFvgMinPct = opt.getFvgMinPct();
        this.silverBulletMinAdx = opt.getMinAdx();
        this.silverBulletMinRr = opt.getMinRr();
        this.silverBulletUsarFiltroHtf = Boolean.TRUE.equals(opt.getUsarFiltroHtf());
        guardarSilverBullet();
    }

    public void guardarSilverBullet() {
        if (isReadOnly()) return;
        try {
            Integer userId = getEffectiveUserId();
            Integer effAccId = this.selectedAccountId != null ? this.selectedAccountId : 1;
            org.springframework.http.HttpHeaders headers = new org.springframework.http.HttpHeaders();
            headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);

            java.util.Map<String, Object> payload = new java.util.HashMap<>();
            payload.put("idUsuario", userId);
            payload.put("idCuenta", effAccId);
            payload.put("symbol", getSelectedSilverBulletPair());
            payload.put("Temporalidad", getSilverBulletTimeframe());
            payload.put("periodo", getSilverBulletDaysBack());
            payload.put("ventana", getSilverBulletVentana());
            payload.put("modoEntrada", getSilverBulletModoEntrada());
            payload.put("fvgMinPct", getSilverBulletFvgMinPct());
            payload.put("minAdx", getSilverBulletMinAdx());
            payload.put("minRr", getSilverBulletMinRr());
            payload.put("maxRr", getSilverBulletMaxRr());
            payload.put("usarFiltroHtf", this.silverBulletUsarFiltroHtf);
            payload.put("operar", this.silverBulletOperar);
            payload.put("accionCierre", this.silverBulletAccionCierre);
            payload.put("tipoCierre", this.silverBulletTipoCierre);
            payload.put("usarBreakEven", this.silverBulletUsarBreakEven);
            payload.put("usarTSL", this.silverBulletUsarTSL);
            payload.put("multiplicadorRiesgo", getSilverBulletMultiplicadorRiesgo());

            SHARED_REST_TEMPLATE.postForEntity(backendUrl + "/api/v1/user-silverbullet/guardar",
                    new org.springframework.http.HttpEntity<>(payload, headers), String.class);

            this.silverBulletExistsInDb = true;
            loadUserSilverBulletList();
            analyzeSilverBulletPair();
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_INFO,
                            "Par SILVER BULLET Guardado", "Configuración guardada para " + getSelectedSilverBulletPair()));
        } catch (Exception e) {
            log.error("Error guardando SILVER BULLET: {}", e.getMessage(), e);
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_ERROR,
                            "Error al Guardar SILVER BULLET", e.getMessage()));
        }
    }

    public void borrarSilverBullet() {
        if (isReadOnly()) return;
        try {
            Integer userId = getEffectiveUserId();
            Integer effAccId = this.selectedAccountId != null ? this.selectedAccountId : 1;
            org.springframework.http.HttpHeaders headers = new org.springframework.http.HttpHeaders();
            headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);
            java.util.Map<String, Object> payload = new java.util.HashMap<>();
            payload.put("idUsuario", userId);
            payload.put("idCuenta", effAccId);
            payload.put("symbol", getSelectedSilverBulletPair());
            if (this.currentSilverBulletId != null) payload.put("id", this.currentSilverBulletId);
            SHARED_REST_TEMPLATE.postForEntity(backendUrl + "/api/v1/user-silverbullet/borrar",
                    new org.springframework.http.HttpEntity<>(payload, headers), String.class);
            this.silverBulletExistsInDb = false;
            this.currentSilverBulletId = null;
            loadUserSilverBulletList();
            if (!this.userSilverBulletList.isEmpty()) {
                onSelectUserSilverBullet(this.userSilverBulletList.get(0));
            } else {
                analyzeSilverBulletPair();
            }
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_INFO,
                            "Par SILVER BULLET Eliminado", "Se removió " + getSelectedSilverBulletPair()));
        } catch (Exception e) {
            log.error("Error borrando SILVER BULLET: {}", e.getMessage(), e);
        }
    }

    public void onSilverBulletOperarToggle() {
        if (isReadOnly()) return;
        try {
            Integer userId = getEffectiveUserId();
            Integer effAccId = this.selectedAccountId != null ? this.selectedAccountId : 1;
            org.springframework.http.HttpHeaders headers = new org.springframework.http.HttpHeaders();
            headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);
            java.util.Map<String, Object> payload = new java.util.HashMap<>();
            payload.put("idUsuario", userId);
            payload.put("idCuenta", effAccId);
            payload.put("symbol", getSelectedSilverBulletPair());
            payload.put("operar", this.silverBulletOperar);
            if (this.currentSilverBulletId != null) payload.put("id", this.currentSilverBulletId);
            SHARED_REST_TEMPLATE.postForEntity(backendUrl + "/api/v1/user-silverbullet/update-operar",
                    new org.springframework.http.HttpEntity<>(payload, headers), String.class);
            loadUserSilverBulletList();
        } catch (Exception e) {
            log.error("Error actualizando operar SILVER BULLET: {}", e.getMessage());
        }
    }

    public void onSilverBulletOperarToggle(UserRatioDto dto) {
        if (dto == null || isReadOnly()) return;
        try {
            org.springframework.http.HttpHeaders headers = new org.springframework.http.HttpHeaders();
            headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);
            java.util.Map<String, Object> payload = new java.util.HashMap<>();
            payload.put("id", dto.getId());
            payload.put("idUsuario", dto.getIdUsuario() != null ? dto.getIdUsuario() : getEffectiveUserId());
            payload.put("idCuenta", dto.getIdCuenta() != null ? dto.getIdCuenta() : this.selectedAccountId);
            payload.put("symbol", dto.getNumerador());
            payload.put("operar", Boolean.TRUE.equals(dto.getOperar()));
            SHARED_REST_TEMPLATE.postForEntity(backendUrl + "/api/v1/user-silverbullet/update-operar",
                    new org.springframework.http.HttpEntity<>(payload, headers), String.class);
            if (this.currentSilverBulletId != null && this.currentSilverBulletId.equals(dto.getId())) {
                this.silverBulletOperar = Boolean.TRUE.equals(dto.getOperar());
            }
        } catch (Exception e) {
            log.error("Error actualizando operar fila SILVER BULLET: {}", e.getMessage());
        }
    }

    public void loadSilverBulletActiveCycles() {
        try {
            if (this.selectedAccountId == null) return;
            String url = backendUrl + "/api/v1/trades/active-summary-silverbullet/" + this.selectedAccountId;
            String resp = SHARED_REST_TEMPLATE.getForObject(url, String.class);
            this.silverBulletActiveCycleSummaryJson = (resp != null && !resp.isEmpty()) ? resp : "[]";
        } catch (Exception e) {
            log.warn("Error cargando posiciones activas SILVER BULLET: {}", e.getMessage());
            this.silverBulletActiveCycleSummaryJson = "[]";
        }
    }

    public void cerrarPosicionSilverBullet(String symbol) {
        dispatchStrategyManualClose("/api/v1/trades/close-silverbullet/", "SILVER BULLET", symbol, null, () -> {
            loadUserSilverBulletList();
            loadSilverBulletActiveCycles();
            analyzeSilverBulletPair();
            loadSilverBulletRealTradesMovimientos();
        });
    }

    public void cerrarPosicionSilverBulletPorParam() {
        java.util.Map<String, String> params = javax.faces.context.FacesContext.getCurrentInstance().getExternalContext().getRequestParameterMap();
        String sym = params.get("closeSymbol");
        if (sym == null || sym.trim().isEmpty()) sym = params.get("symbol");
        String idStr = params.get("closeIdTrade");
        if (idStr == null || idStr.trim().isEmpty()) idStr = params.get("idTrade");
        Integer idTr = (idStr != null && !idStr.trim().isEmpty()) ? Integer.valueOf(idStr.trim()) : null;
        if ((sym == null || sym.trim().isEmpty()) && idTr == null) {
            log.warn("Bloqueado cierre individual SILVER BULLET sin symbol ni idTrade para evitar cierre masivo.");
            return;
        }
        dispatchStrategyManualClose("/api/v1/trades/close-silverbullet/", "SILVER BULLET", sym, idTr, () -> {
            loadUserSilverBulletList();
            loadSilverBulletActiveCycles();
            analyzeSilverBulletPair();
            loadSilverBulletRealTradesMovimientos();
        });
    }

    public void loadSilverBulletRealTradesMovimientos() {
        try {
            if (this.silverBulletRealTradesStartDate == null) {
                this.silverBulletRealTradesStartDate = new java.util.Date(System.currentTimeMillis() - 7L * 24 * 3600 * 1000);
            }
            if (this.silverBulletRealTradesEndDate == null) {
                this.silverBulletRealTradesEndDate = new java.util.Date();
            }
            String encSym = java.net.URLEncoder.encode(getSelectedSilverBulletPair(), "UTF-8");
            java.text.SimpleDateFormat sdf = new java.text.SimpleDateFormat("yyyy-MM-dd");
            String url = String.format("%s/api/v1/trades/movimientos/%s?pairB=%s&strategy=SILVERBULLET%s&startDate=%s&endDate=%s",
                    backendUrl, encSym, encSym,
                    this.selectedAccountId != null ? ("&idCuenta=" + this.selectedAccountId) : "",
                    sdf.format(this.silverBulletRealTradesStartDate),
                    sdf.format(this.silverBulletRealTradesEndDate));
            String resp = SHARED_REST_TEMPLATE.getForObject(url, String.class);
            if (resp != null && !resp.isEmpty()) {
                JsonNode root = SHARED_MAPPER.readTree(resp);
                JsonNode sNode = root.path("summary");
                RealTradesSummaryDto sum = new RealTradesSummaryDto();
                sum.setTotalTrades(sNode.path("totalTrades").asInt(0));
                sum.setOpenTrades(sNode.path("openTrades").asInt(0));
                sum.setClosedTrades(sNode.path("closedTrades").asInt(0));
                sum.setWinningTrades(sNode.path("winningTrades").asInt(0));
                sum.setLosingTrades(sNode.path("losingTrades").asInt(0));
                sum.setWinRate(sNode.path("winRate").asDouble(0.0));
                sum.setProfitFactor(sNode.path("profitFactor").asDouble(0.0));
                sum.setNetProfit(sNode.path("netProfit").asDouble(0.0));
                sum.setTotalReturnPct(sNode.path("totalReturnPct").asDouble(0.0));
                this.silverBulletRealTradesSummary = sum;

                JsonNode eq = root.path("equityCurve");
                this.silverBulletRealTradesEquityCurveJson = eq.isArray() ? SHARED_MAPPER.writeValueAsString(eq) : "[]";

                List<RealTradeItemDto> items = new ArrayList<>();
                JsonNode tArr = root.path("trades");
                this.silverBulletRealTradesJson = (tArr != null && tArr.isArray()) ? SHARED_MAPPER.writeValueAsString(tArr) : "[]";
                int idx = 1;
                double totSz = 0.0, totComm = 0.0, totNet = 0.0;
                if (tArr != null && tArr.isArray()) {
                    for (JsonNode tn : tArr) {
                        RealTradeItemDto item = new RealTradeItemDto();
                        int entryNo = idx++;
                        item.setTradeNum(entryNo);
                        item.setCycleNum(tn.path("cycleNum").asInt(entryNo));
                        item.setIdTrade(tn.path("idTrade").asInt(0));
                        item.setTicketId(tn.path("ticketId").asText("-"));
                        item.setSymbol(tn.path("symbol").asText(getSelectedSilverBulletPair()));
                        item.setDirection(tn.path("direction").asText(""));
                        double sz = tn.path("size").asDouble(0.0);
                        double nPnl = tn.path("netPnl").asDouble(0.0);
                        double comm = tn.path("commission").asDouble(0.0);
                        item.setSize(sz);
                        item.setEntryPrice(tn.path("entryPrice").asDouble(0.0));
                        item.setExitPrice(tn.path("exitPrice").asDouble(0.0));
                        item.setOpenTime(tn.path("openTime").asText("-"));
                        item.setCloseTime(tn.path("closeTime").asText("-"));
                        item.setPnl(tn.path("pnl").asDouble(0.0));
                        item.setNetPnl(nPnl);
                        item.setCommission(comm);
                        item.setStatus(tn.path("status").asText("CLOSED"));
                        item.setWin(tn.path("isWin").asBoolean(item.getNetPnl() >= 0));
                        totSz += sz; totComm += comm; totNet += nPnl;
                        items.add(item);
                    }
                    if (!items.isEmpty()) {
                        RealTradeItemDto totalRow = new RealTradeItemDto();
                        totalRow.setSubtotal(true);
                        totalRow.setTradeCount(items.size());
                        totalRow.setSize(totSz);
                        totalRow.setCommission(totComm);
                        totalRow.setNetPnl(totNet);
                        totalRow.setPnl(totNet + totComm);
                        items.add(totalRow);
                    }
                }
                this.silverBulletRealTradesList = items;
            }
        } catch (Exception e) {
            log.error("Error en loadSilverBulletRealTradesMovimientos: {}", e.getMessage());
        }
    }

    // =========================================================================
    // SECCIÓN ESTRATEGIA 6: QTREND (Sentinel SuperTrend ATR Stop + Q-Trend EMAs)
    // =========================================================================
    private int activeQTrendTabIndex = 0;
    private String activeQTrendAccordionIndex = "0";
    private List<UserRatioDto> userQTrendList = new ArrayList<>();
    private UserRatioDto selectedUserQTrend;
    private boolean qtrendExistsInDb = false;
    private Integer currentQTrendId = null;

    private String selectedQTrendPair = "EUR/USD";
    private String qtrendTimeframe = "15min";
    private Integer qtrendDaysBack = 60;
    private Integer qtrendSupertrendPeriod = 10;
    private Double qtrendSupertrendMultiplier = 3.0;
    private Integer qtrendFast = 11;
    private Integer qtrendSlow = 26;
    private Double qtrendMinRr = 1.5;
    private Integer qtrendMaxCrossAge = 3;
    private boolean qtrendUsarFiltroAtr = true;
    private boolean qtrendOperar = false;
    private String qtrendAccionCierre = "Continua";
    private String qtrendTipoCierre = "Estructural";
    private boolean qtrendUsarBreakEven = true;
    private boolean qtrendUsarTSL = false;
    private Double qtrendMultiplicadorRiesgo = 1.0;

    private String qtrendHistoryJson = "[]";
    private String qtrendStateJson = "{}";
    private String qtrendActiveTradesJson = "[]";
    private String qtrendSignalsJson = "[]";
    private String qtrendActiveCycleSummaryJson = "[]";

    private String qtrendRealTradesJson = "[]";
    private RealTradesSummaryDto qtrendRealTradesSummary = new RealTradesSummaryDto();
    private String qtrendRealTradesEquityCurveJson = "[]";
    private List<RealTradeItemDto> qtrendRealTradesList = new ArrayList<>();
    private java.util.Date qtrendRealTradesStartDate = new java.util.Date(System.currentTimeMillis() - 7L * 24 * 3600 * 1000);
    private java.util.Date qtrendRealTradesEndDate = new java.util.Date();

    private String qtrendBtTradesJson = "[]";
    private String qtrendBtEquityCurveJson = "[]";
    private List<SignalTradeDto> qtrendBtTradesList = new ArrayList<>();
    private SignalBacktestMetricsDto qtrendBtMetrics = new SignalBacktestMetricsDto();
    private List<QTrendOptimizerDto> qtrendOptimizerList = new ArrayList<>();

    public int getActiveQTrendTabIndex() { return activeQTrendTabIndex; }
    public void setActiveQTrendTabIndex(int activeQTrendTabIndex) { this.activeQTrendTabIndex = activeQTrendTabIndex; }
    public String getActiveQTrendAccordionIndex() { return activeQTrendAccordionIndex; }
    public void setActiveQTrendAccordionIndex(String activeQTrendAccordionIndex) { this.activeQTrendAccordionIndex = activeQTrendAccordionIndex; }

    public void onQTrendTabChange(org.primefaces.event.TabChangeEvent event) {
        if (event != null && event.getComponent() instanceof org.primefaces.component.tabview.TabView) {
            org.primefaces.component.tabview.TabView tv = (org.primefaces.component.tabview.TabView) event.getComponent();
            this.activeQTrendTabIndex = tv.getActiveIndex();
            if (this.activeQTrendTabIndex == 3) {
                loadQTrendRealTradesMovimientos();
            }
        }
    }

    public void onQTrendAccordionTabChange(org.primefaces.event.TabChangeEvent event) {
        if (event != null && event.getComponent() instanceof org.primefaces.component.accordionpanel.AccordionPanel) {
            org.primefaces.component.accordionpanel.AccordionPanel ap = (org.primefaces.component.accordionpanel.AccordionPanel) event.getComponent();
            this.activeQTrendAccordionIndex = ap.getActiveIndex();
            if ("2".equals(this.activeQTrendAccordionIndex)) {
                loadQTrendActiveCycles();
            }
        }
    }

    public List<UserRatioDto> getUserQTrendList() { return userQTrendList; }
    public void setUserQTrendList(List<UserRatioDto> userQTrendList) { this.userQTrendList = userQTrendList; }
    public UserRatioDto getSelectedUserQTrend() { return selectedUserQTrend; }
    public void setSelectedUserQTrend(UserRatioDto selectedUserQTrend) { this.selectedUserQTrend = selectedUserQTrend; }
    public boolean isQtrendExistsInDb() { return qtrendExistsInDb; }
    public Integer getCurrentQTrendId() { return currentQTrendId; }

    public String getSelectedQTrendPair() { return selectedQTrendPair != null ? selectedQTrendPair : "EUR/USD"; }
    public void setSelectedQTrendPair(String selectedQTrendPair) { this.selectedQTrendPair = selectedQTrendPair; }
    public String getQtrendTimeframe() { return qtrendTimeframe != null ? qtrendTimeframe : "15min"; }
    public void setQtrendTimeframe(String qtrendTimeframe) { this.qtrendTimeframe = qtrendTimeframe; }
    public Integer getQtrendDaysBack() { return qtrendDaysBack != null ? qtrendDaysBack : 60; }
    public void setQtrendDaysBack(Integer qtrendDaysBack) { this.qtrendDaysBack = qtrendDaysBack; }
    public Integer getQtrendSupertrendPeriod() { return qtrendSupertrendPeriod != null ? qtrendSupertrendPeriod : 10; }
    public void setQtrendSupertrendPeriod(Integer p) { this.qtrendSupertrendPeriod = p; }
    public Double getQtrendSupertrendMultiplier() { return qtrendSupertrendMultiplier != null ? qtrendSupertrendMultiplier : 3.0; }
    public void setQtrendSupertrendMultiplier(Double m) { this.qtrendSupertrendMultiplier = m; }
    public Integer getQtrendFast() { return qtrendFast != null ? qtrendFast : 11; }
    public void setQtrendFast(Integer f) { this.qtrendFast = f; }
    public Integer getQtrendSlow() { return qtrendSlow != null ? qtrendSlow : 26; }
    public void setQtrendSlow(Integer s) { this.qtrendSlow = s; }
    public Double getQtrendMinRr() { return qtrendMinRr != null ? qtrendMinRr : 1.5; }
    public void setQtrendMinRr(Double r) { this.qtrendMinRr = r; }
    public Integer getQtrendMaxCrossAge() { return qtrendMaxCrossAge != null ? qtrendMaxCrossAge : 3; }
    public void setQtrendMaxCrossAge(Integer a) { this.qtrendMaxCrossAge = a; }
    public boolean isQtrendUsarFiltroAtr() { return qtrendUsarFiltroAtr; }
    public void setQtrendUsarFiltroAtr(boolean b) { this.qtrendUsarFiltroAtr = b; }
    public boolean isQtrendOperar() { return qtrendOperar; }
    public void setQtrendOperar(boolean b) { this.qtrendOperar = b; }
    public boolean isQtrendUsarBreakEven() { return qtrendUsarBreakEven; }
    public void setQtrendUsarBreakEven(boolean b) { this.qtrendUsarBreakEven = b; }
    public boolean isQtrendUsarTSL() { return qtrendUsarTSL; }
    public void setQtrendUsarTSL(boolean b) { this.qtrendUsarTSL = b; }
    public Double getQtrendMultiplicadorRiesgo() { return qtrendMultiplicadorRiesgo != null ? qtrendMultiplicadorRiesgo : 1.0; }
    public void setQtrendMultiplicadorRiesgo(Double d) { this.qtrendMultiplicadorRiesgo = d; }

    public String getQtrendHistoryJson() { return qtrendHistoryJson; }
    public String getQtrendStateJson() { return qtrendStateJson; }
    public String getQtrendActiveTradesJson() { return qtrendActiveTradesJson; }
    public String getQtrendSignalsJson() { return qtrendSignalsJson; }
    public String getQtrendActiveCycleSummaryJson() { return qtrendActiveCycleSummaryJson; }
    public String getQtrendRealTradesJson() { return qtrendRealTradesJson; }
    public RealTradesSummaryDto getQtrendRealTradesSummary() { return qtrendRealTradesSummary; }
    public String getQtrendRealTradesEquityCurveJson() { return qtrendRealTradesEquityCurveJson; }
    public List<RealTradeItemDto> getQtrendRealTradesList() { return qtrendRealTradesList; }
    public java.util.Date getQtrendRealTradesStartDate() { return qtrendRealTradesStartDate; }
    public void setQtrendRealTradesStartDate(java.util.Date d) { this.qtrendRealTradesStartDate = d; }
    public java.util.Date getQtrendRealTradesEndDate() { return qtrendRealTradesEndDate; }
    public void setQtrendRealTradesEndDate(java.util.Date d) { this.qtrendRealTradesEndDate = d; }
    public List<SignalTradeDto> getQtrendBtTradesList() { return qtrendBtTradesList; }
    public SignalBacktestMetricsDto getQtrendBtMetrics() { return qtrendBtMetrics; }
    public List<QTrendOptimizerDto> getQtrendOptimizerList() { return qtrendOptimizerList; }

    public String getQtrendCalibrationTabTitle() {
        return (this.currentQTrendId != null && this.currentQTrendId > 0)
                ? ("2. Calibración " + this.currentQTrendId + " (" + getSelectedQTrendPair() + ")")
                : ("2. Calibración (" + getSelectedQTrendPair() + ")");
    }

    public void initQTrendState() {
        try {
            loadUserQTrendList();
            loadQTrendActiveCycles();
            if (this.userQTrendList != null && !this.userQTrendList.isEmpty()) {
                onSelectUserQTrend(this.userQTrendList.get(0));
            } else {
                this.qtrendExistsInDb = false;
                this.currentQTrendId = null;
                analyzeQTrendPair();
            }
        } catch (Exception e) {
            log.warn("Error inicializando estado QTREND: {}", e.getMessage());
        }
    }

    public void loadUserQTrendList() {
        try {
            Integer userId = getEffectiveUserId();
            String url = backendUrl + "/api/v1/user-qtrend/" + userId + (this.selectedAccountId != null ? ("?idCuenta=" + this.selectedAccountId) : "");
            String resp = SHARED_REST_TEMPLATE.getForObject(url, String.class);
            List<UserRatioDto> list = new ArrayList<>();
            if (resp != null && !resp.isEmpty()) {
                JsonNode root = SHARED_MAPPER.readTree(resp);
                if (root.isArray()) {
                    for (JsonNode n : root) {
                        UserRatioDto dto = new UserRatioDto();
                        dto.setId(n.path("id").asInt());
                        dto.setIdUsuario(n.path("idUsuario").asInt(userId));
                        dto.setIdCuenta(n.path("idCuenta").asInt(this.selectedAccountId != null ? this.selectedAccountId : 1));
                        dto.setNumerador(n.path("symbol").asText("EUR/USD"));
                        dto.setTemporalidad(n.path("Temporalidad").asText("15min"));
                        dto.setPeriodo(n.path("periodo").asInt(60));
                        dto.setSupertrendPeriod(n.path("supertrendPeriod").asInt(10));
                        dto.setSupertrendMultiplier(n.path("supertrendMultiplier").asDouble(3.0));
                        dto.setQtrendFast(n.path("qtrendFast").asInt(11));
                        dto.setQtrendSlow(n.path("qtrendSlow").asInt(26));
                        dto.setMinRr(n.path("minRr").asDouble(1.5));
                        dto.setMaxCrossAge(n.path("maxCrossAge").asInt(3));
                        dto.setUsarFiltroAtr(n.path("usarFiltroAtr").asBoolean(true));
                        dto.setOperar(n.path("operar").asBoolean(false));
                        dto.setUsarBreakEven(n.path("usarBreakEven").asBoolean(true));
                        dto.setUsarTSL(n.path("usarTSL").asBoolean(false));
                        dto.setMultiplicadorRiesgo(n.path("multiplicadorRiesgo").asDouble(1.0));
                        dto.setHasOpenTrades(n.path("hasOpenTrades").asBoolean(false));
                        dto.setPnlPct(n.path("pnlPct").asDouble(0.0));
                        dto.setTotalWeekMargin(n.path("totalWeekMargin").asDouble(0.0));
                        dto.setCompatible(n.path("compatible").asBoolean(true));
                        dto.setInsufficientCapital(n.path("insufficientCapital").asBoolean(false));
                        dto.setInsufficientCapitalReason(n.path("insufficientCapitalReason").asText(""));
                        dto.setLossUsdAlert(n.path("lossUsdAlert").asBoolean(false));
                        dto.setLossUsdLimit(n.path("lossUsdLimit").asDouble(0.0));
                        dto.setPorcentajePerdida(n.path("porcentajePerdida").asDouble(1.5));
                        dto.setPriorityRank(n.path("priorityRank").asInt(999999));
                        dto.setIncompatibleReason(n.path("incompatibleReason").asText(""));
                        dto.setNetProfit(n.path("netProfit").asDouble(0.0));
                        dto.setOpenPnl(n.path("openPnl").asDouble(0.0));
                        dto.setClosedTrades(n.path("closedTrades").asInt(0));
                        dto.setOpenTrades(n.path("openTrades").asInt(0));
                        dto.setWinningTrades(n.path("winningTrades").asInt(0));
                        dto.setWinRate(n.path("winRate").asDouble(0.0));
                        list.add(dto);
                    }
                }
            }
            sortSec1ByPlaDescThenAlpha(list);
            this.userQTrendList = list;
        } catch (Exception e) {
            log.error("Error cargando userQTREND: {}", e.getMessage());
            this.userQTrendList = new ArrayList<>();
        }
    }

    public void onQTrendRowSelect(org.primefaces.event.SelectEvent<UserRatioDto> event) {
        if (event != null && event.getObject() != null) onSelectUserQTrend(event.getObject());
    }

    public void onSelectUserQTrend(UserRatioDto dto) {
        if (dto == null) return;
        this.selectedUserQTrend = dto;
        this.qtrendExistsInDb = true;
        this.currentQTrendId = dto.getId();
        this.selectedQTrendPair = dto.getNumerador();
        this.qtrendTimeframe = dto.getTemporalidad() != null ? dto.getTemporalidad() : "15min";
        this.qtrendDaysBack = dto.getPeriodo() != null ? dto.getPeriodo() : 60;
        this.qtrendSupertrendPeriod = dto.getSupertrendPeriod();
        this.qtrendSupertrendMultiplier = dto.getSupertrendMultiplier();
        this.qtrendFast = dto.getQtrendFast();
        this.qtrendSlow = dto.getQtrendSlow();
        this.qtrendMinRr = dto.getMinRr() != null ? dto.getMinRr() : 1.5;
        this.qtrendMaxCrossAge = dto.getMaxCrossAge();
        this.qtrendUsarFiltroAtr = Boolean.TRUE.equals(dto.getUsarFiltroAtr());
        this.qtrendOperar = Boolean.TRUE.equals(dto.getOperar());
        this.qtrendUsarBreakEven = dto.getUsarBreakEven() != null ? dto.getUsarBreakEven() : true;
        this.qtrendUsarTSL = dto.getUsarTSL() != null ? dto.getUsarTSL() : false;
        this.qtrendMultiplicadorRiesgo = dto.getMultiplicadorRiesgo() != null ? dto.getMultiplicadorRiesgo() : 1.0;
        this.activeQTrendAccordionIndex = "1";
        analyzeQTrendPair();
        loadQTrendRealTradesMovimientos();
    }

    public void onQTrendSymbolChange() {
        try {
            Integer userId = getEffectiveUserId();
            Integer effAccId = this.selectedAccountId != null ? this.selectedAccountId : 1;
            String encSym = java.net.URLEncoder.encode(getSelectedQTrendPair(), "UTF-8");
            String url = backendUrl + "/api/v1/user-qtrend/buscar?idUsuario=" + userId + "&idCuenta=" + effAccId + "&symbol=" + encSym;
            String resp = SHARED_REST_TEMPLATE.getForObject(url, String.class);
            if (resp != null && !resp.isEmpty() && !"null".equalsIgnoreCase(resp.trim())) {
                JsonNode n = SHARED_MAPPER.readTree(resp);
                this.qtrendExistsInDb = true;
                this.currentQTrendId = n.has("id") ? n.path("id").asInt() : null;
                this.qtrendTimeframe = n.path("Temporalidad").asText("15min");
                this.qtrendDaysBack = n.path("periodo").asInt(60);
                this.qtrendSupertrendPeriod = n.path("supertrendPeriod").asInt(10);
                this.qtrendSupertrendMultiplier = n.path("supertrendMultiplier").asDouble(3.0);
                this.qtrendFast = n.path("qtrendFast").asInt(11);
                this.qtrendSlow = n.path("qtrendSlow").asInt(26);
                this.qtrendMinRr = n.path("minRr").asDouble(1.5);
                this.qtrendMaxCrossAge = n.path("maxCrossAge").asInt(3);
                this.qtrendUsarFiltroAtr = n.path("usarFiltroAtr").asBoolean(true);
                this.qtrendOperar = n.path("operar").asBoolean(false);
                this.qtrendUsarBreakEven = n.path("usarBreakEven").asBoolean(true);
                this.qtrendUsarTSL = n.path("usarTSL").asBoolean(false);
            } else {
                this.qtrendExistsInDb = false;
                this.currentQTrendId = null;
            }
        } catch (Exception e) {
            this.qtrendExistsInDb = false;
            this.currentQTrendId = null;
        }
        analyzeQTrendPair();
        loadQTrendRealTradesMovimientos();
    }

    private String buildQTrendAnalysisUrl(boolean liveOnly) throws Exception {
        Integer effAccId = this.selectedAccountId != null ? this.selectedAccountId : 1;
        String encSym = java.net.URLEncoder.encode(getSelectedQTrendPair(), "UTF-8");
        return String.format(java.util.Locale.US,
                "%s/api/v1/qtrend/analysis/%s?timeframe=%s&days=%d%s&idCuenta=%d&multiplicadorRiesgo=%.2f&supertrendPeriod=%d&supertrendMultiplier=%.2f&qtrendFast=%d&qtrendSlow=%d&minRr=%.2f&maxCrossAge=%d&usarFiltroAtr=%s&usarBreakEven=%s",
                backendUrl, encSym, getQtrendTimeframe(), getQtrendDaysBack(),
                liveOnly ? "&live_only=true" : "",
                effAccId, getQtrendMultiplicadorRiesgo(),
                getQtrendSupertrendPeriod(), getQtrendSupertrendMultiplier(),
                getQtrendFast(), getQtrendSlow(), getQtrendMinRr(),
                getQtrendMaxCrossAge(), this.qtrendUsarFiltroAtr, this.qtrendUsarBreakEven);
    }

    public void pollQTrendLive() {
        if (!"QTREND".equalsIgnoreCase(this.activeStrategy)) return;
        try {
            String resp = SHARED_REST_TEMPLATE.getForObject(buildQTrendAnalysisUrl(true), String.class);
            if (resp != null && !resp.isEmpty()) {
                JsonNode root = SHARED_MAPPER.readTree(resp);
                JsonNode hist = root.path("history");
                if (hist.isArray()) this.qtrendHistoryJson = SHARED_MAPPER.writeValueAsString(hist);
                JsonNode cs = root.path("currentState");
                this.qtrendStateJson = (cs != null && !cs.isMissingNode() && !cs.isNull()) ? SHARED_MAPPER.writeValueAsString(cs) : "{}";
                JsonNode at = root.path("activeTrades");
                this.qtrendActiveTradesJson = (at.isArray() && at.size() > 0) ? SHARED_MAPPER.writeValueAsString(at) : "[]";
                JsonNode sg = root.path("signals");
                this.qtrendSignalsJson = (sg.isArray() && sg.size() > 0) ? SHARED_MAPPER.writeValueAsString(sg) : "[]";
            }
            loadQTrendActiveCycles();
        } catch (Exception e) {
            log.error("Error en pollQTrendLive: {}", e.getMessage());
        }
    }

    public void analyzeQTrendPair() {
        try {
            String resp = SHARED_REST_TEMPLATE.getForObject(buildQTrendAnalysisUrl(false), String.class);
            if (resp != null && !resp.isEmpty()) {
                JsonNode root = SHARED_MAPPER.readTree(resp);
                JsonNode hist = root.path("history");
                this.qtrendHistoryJson = hist.isArray() ? SHARED_MAPPER.writeValueAsString(hist) : "[]";
                JsonNode cs = root.path("currentState");
                this.qtrendStateJson = (cs != null && !cs.isMissingNode() && !cs.isNull()) ? SHARED_MAPPER.writeValueAsString(cs) : "{}";
                JsonNode at = root.path("activeTrades");
                this.qtrendActiveTradesJson = (at.isArray() && at.size() > 0) ? SHARED_MAPPER.writeValueAsString(at) : "[]";
                JsonNode sg = root.path("signals");
                this.qtrendSignalsJson = (sg.isArray() && sg.size() > 0) ? SHARED_MAPPER.writeValueAsString(sg) : "[]";

                JsonNode bt = root.path("backtest");
                if (!bt.isMissingNode() && !bt.isNull()) {
                    JsonNode eq = bt.path("equityCurve");
                    this.qtrendBtEquityCurveJson = eq.isArray() ? SHARED_MAPPER.writeValueAsString(eq) : "[]";
                    JsonNode trs = bt.path("trades");
                    this.qtrendBtTradesJson = trs.isArray() ? SHARED_MAPPER.writeValueAsString(trs) : "[]";
                    List<SignalTradeDto> tList = new ArrayList<>();
                    if (trs.isArray()) {
                        for (JsonNode tn : trs) {
                            SignalTradeDto st = new SignalTradeDto();
                            st.setSignalType("QTREND");
                            st.setDirection(tn.path("direction").asText("LARGO"));
                            st.setEntryDate(tn.path("entryDate").asText(""));
                            st.setExitDate(tn.path("exitDate").asText(""));
                            st.setEntryPriceA(tn.path("entryPrice").asDouble(0.0));
                            st.setExitPriceA(tn.path("exitPrice").asDouble(0.0));
                            st.setPipsA(tn.path("pips").asDouble(0.0));
                            double tradePnl = tn.path("pnl").asDouble(0.0);
                            st.setPnl(tradePnl);
                            st.setIsWin(tradePnl >= 0.0);
                            st.setExitReason(tn.path("exitReason").asText(""));
                            applyStandardBtTradeFields(st, tn);
                            tList.add(st);
                        }
                    }
                    this.qtrendBtTradesList = tList;

                    JsonNode m = bt.path("metrics");
                    SignalBacktestMetricsDto bm = new SignalBacktestMetricsDto();
                    bm.setTotalTrades(m.path("totalTrades").asInt(0));
                    bm.setWinningTrades(m.path("winningTrades").asInt(0));
                    bm.setLosingTrades(m.path("losingTrades").asInt(0));
                    bm.setWinRate(m.path("winRate").asDouble(0.0));
                    bm.setProfitFactor(m.path("profitFactor").asDouble(0.0));
                    bm.setNetProfit(m.path("netProfit").asDouble(0.0));
                    bm.setMaxDrawdown(m.path("maxDrawdownPct").asDouble(0.0));
                    applyStandardBtCapitalMetrics(bm, m, null);
                    this.qtrendBtMetrics = bm;
                }
            }
        } catch (Exception e) {
            log.error("Error analizando QTREND {}: {}", this.selectedQTrendPair, e.getMessage());
            this.qtrendHistoryJson = "[]";
            this.qtrendSignalsJson = "[]";
        }
    }

    public void optimizarQTrendPair() {
        if (isReadOnly()) return;
        try {
            Integer effAccId = this.selectedAccountId != null ? this.selectedAccountId : 1;
            String encSym = java.net.URLEncoder.encode(getSelectedQTrendPair(), "UTF-8");
            String url = backendUrl + "/api/v1/qtrend/optimize/" + encSym + "?timeframe=" + getQtrendTimeframe() + "&idCuenta=" + effAccId + "&days=" + getQtrendDaysBack();
            org.springframework.http.HttpHeaders headers = new org.springframework.http.HttpHeaders();
            headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);
            org.springframework.http.ResponseEntity<String> resp = OPTIMIZER_REST_TEMPLATE.postForEntity(url, new org.springframework.http.HttpEntity<>("{}", headers), String.class);
            if (resp.getBody() != null) {
                JsonNode root = SHARED_MAPPER.readTree(resp.getBody());
                JsonNode opt = root.path("optimal");
                JsonNode m = root.path("metrics");
                String rec = root.path("recommendation").asText("NEUTRAL");
                if (!opt.isMissingNode() && !opt.isNull()) {
                    if (opt.has("supertrendPeriod")) this.qtrendSupertrendPeriod = opt.path("supertrendPeriod").asInt(10);
                    if (opt.has("supertrendMultiplier")) this.qtrendSupertrendMultiplier = opt.path("supertrendMultiplier").asDouble(3.0);
                    if (opt.has("qtrendFast")) this.qtrendFast = opt.path("qtrendFast").asInt(11);
                    if (opt.has("qtrendSlow")) this.qtrendSlow = opt.path("qtrendSlow").asInt(26);
                    if (opt.has("minRr")) this.qtrendMinRr = opt.path("minRr").asDouble(1.5);
                    analyzeQTrendPair();
                    String detail = String.format(java.util.Locale.US,
                            "ST(%d, %.1f) | EMAs %d/%d | R:R %.1f:1 | WR: %.1f%% | PF: %.2f | PnL: $%.2f | %s",
                            this.qtrendSupertrendPeriod, this.qtrendSupertrendMultiplier, this.qtrendFast, this.qtrendSlow,
                            this.qtrendMinRr, m.path("winRate").asDouble(0.0), m.path("profitFactor").asDouble(0.0), m.path("netProfit").asDouble(0.0), rec);
                    javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                            new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_INFO,
                                    "Auto-Calibración QTREND Exitosa", detail));
                }
            }
        } catch (Exception e) {
            log.error("Error calibrando QTREND: {}", e.getMessage());
        }
    }

    public void optimizarTodosQTrend() {
        if (isReadOnly()) return;
        try {
            Integer effAccId = this.selectedAccountId != null ? this.selectedAccountId : 1;
            String url = backendUrl + "/api/v1/qtrend/optimize-all?timeframe=" + getQtrendTimeframe() + "&idCuenta=" + effAccId + "&days=60";
            org.springframework.http.HttpHeaders headers = new org.springframework.http.HttpHeaders();
            headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);
            org.springframework.http.ResponseEntity<String> resp = OPTIMIZER_REST_TEMPLATE.postForEntity(url, new org.springframework.http.HttpEntity<>("{}", headers), String.class);
            List<QTrendOptimizerDto> list = new ArrayList<>();
            if (resp.getBody() != null) {
                JsonNode recs = SHARED_MAPPER.readTree(resp.getBody()).path("recommendations");
                if (recs.isArray()) {
                    for (JsonNode n : recs) {
                        QTrendOptimizerDto dto = new QTrendOptimizerDto();
                        dto.setSymbol(n.path("symbol").asText(""));
                        dto.setRecommendation(n.path("recommendation").asText("NEUTRAL"));
                        dto.setSupertrendPeriod(n.path("supertrendPeriod").asInt(10));
                        dto.setSupertrendMultiplier(n.path("supertrendMultiplier").asDouble(3.0));
                        dto.setQtrendFast(n.path("qtrendFast").asInt(11));
                        dto.setQtrendSlow(n.path("qtrendSlow").asInt(26));
                        dto.setMinRr(n.path("minRr").asDouble(1.5));
                        dto.setWinRate(n.path("winRate").asDouble(0.0));
                        dto.setProfitFactor(n.path("profitFactor").asDouble(0.0));
                        dto.setNetProfit(n.path("netProfit").asDouble(0.0));
                        dto.setMaxDrawdownPct(n.path("maxDrawdownPct").asDouble(0.0));
                        dto.setTotalTrades(n.path("totalTrades").asInt(0));
                        dto.setScore(n.path("score").asDouble(0.0));
                        list.add(dto);
                    }
                }
            }
            this.qtrendOptimizerList = list;
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_INFO,
                            "Optimización QTREND Finalizada", "Se analizaron " + list.size() + " emisoras."));
        } catch (Exception e) {
            log.error("Error optimizando universo QTREND: {}", e.getMessage());
        }
    }

    public void aplicarRecomendacionQTrend(QTrendOptimizerDto opt) {
        if (opt == null || isReadOnly()) return;
        this.selectedQTrendPair = opt.getSymbol();
        this.qtrendSupertrendPeriod = opt.getSupertrendPeriod();
        this.qtrendSupertrendMultiplier = opt.getSupertrendMultiplier();
        this.qtrendFast = opt.getQtrendFast();
        this.qtrendSlow = opt.getQtrendSlow();
        this.qtrendMinRr = opt.getMinRr();
        guardarQTrend();
    }

    public void guardarQTrend() {
        if (isReadOnly()) return;
        try {
            org.springframework.http.HttpHeaders headers = new org.springframework.http.HttpHeaders();
            headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);
            java.util.Map<String, Object> payload = new java.util.HashMap<>();
            payload.put("idUsuario", getEffectiveUserId());
            payload.put("idCuenta", this.selectedAccountId != null ? this.selectedAccountId : 1);
            payload.put("symbol", getSelectedQTrendPair());
            payload.put("Temporalidad", getQtrendTimeframe());
            payload.put("periodo", getQtrendDaysBack());
            payload.put("supertrendPeriod", getQtrendSupertrendPeriod());
            payload.put("supertrendMultiplier", getQtrendSupertrendMultiplier());
            payload.put("qtrendFast", getQtrendFast());
            payload.put("qtrendSlow", getQtrendSlow());
            payload.put("minRr", getQtrendMinRr());
            payload.put("maxCrossAge", getQtrendMaxCrossAge());
            payload.put("usarFiltroAtr", this.qtrendUsarFiltroAtr);
            payload.put("operar", this.qtrendOperar);
            payload.put("accionCierre", this.qtrendAccionCierre);
            payload.put("tipoCierre", this.qtrendTipoCierre);
            payload.put("usarBreakEven", this.qtrendUsarBreakEven);
            payload.put("usarTSL", this.qtrendUsarTSL);
            payload.put("multiplicadorRiesgo", getQtrendMultiplicadorRiesgo());

            SHARED_REST_TEMPLATE.postForEntity(backendUrl + "/api/v1/user-qtrend/guardar",
                    new org.springframework.http.HttpEntity<>(payload, headers), String.class);
            this.qtrendExistsInDb = true;
            loadUserQTrendList();
            analyzeQTrendPair();
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_INFO,
                            "Par QTREND Guardado", "Configuración guardada para " + getSelectedQTrendPair()));
        } catch (Exception e) {
            log.error("Error guardando QTREND: {}", e.getMessage());
        }
    }

    public void borrarQTrend() {
        if (isReadOnly()) return;
        try {
            org.springframework.http.HttpHeaders headers = new org.springframework.http.HttpHeaders();
            headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);
            java.util.Map<String, Object> payload = new java.util.HashMap<>();
            payload.put("idUsuario", getEffectiveUserId());
            payload.put("idCuenta", this.selectedAccountId != null ? this.selectedAccountId : 1);
            payload.put("symbol", getSelectedQTrendPair());
            if (this.currentQTrendId != null) payload.put("id", this.currentQTrendId);
            SHARED_REST_TEMPLATE.postForEntity(backendUrl + "/api/v1/user-qtrend/borrar",
                    new org.springframework.http.HttpEntity<>(payload, headers), String.class);
            this.qtrendExistsInDb = false;
            this.currentQTrendId = null;
            loadUserQTrendList();
            if (!this.userQTrendList.isEmpty()) onSelectUserQTrend(this.userQTrendList.get(0));
            else analyzeQTrendPair();
        } catch (Exception e) {
            log.error("Error borrando QTREND: {}", e.getMessage());
        }
    }

    public void onQTrendOperarToggle() {
        if (isReadOnly()) return;
        try {
            org.springframework.http.HttpHeaders headers = new org.springframework.http.HttpHeaders();
            headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);
            java.util.Map<String, Object> payload = new java.util.HashMap<>();
            payload.put("idUsuario", getEffectiveUserId());
            payload.put("idCuenta", this.selectedAccountId != null ? this.selectedAccountId : 1);
            payload.put("symbol", getSelectedQTrendPair());
            payload.put("operar", this.qtrendOperar);
            if (this.currentQTrendId != null) payload.put("id", this.currentQTrendId);
            SHARED_REST_TEMPLATE.postForEntity(backendUrl + "/api/v1/user-qtrend/update-operar",
                    new org.springframework.http.HttpEntity<>(payload, headers), String.class);
            loadUserQTrendList();
        } catch (Exception e) {
            log.error("Error actualizando operar QTREND: {}", e.getMessage());
        }
    }

    public void onQTrendOperarToggle(UserRatioDto dto) {
        if (dto == null || isReadOnly()) return;
        try {
            org.springframework.http.HttpHeaders headers = new org.springframework.http.HttpHeaders();
            headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);
            java.util.Map<String, Object> payload = new java.util.HashMap<>();
            payload.put("id", dto.getId());
            payload.put("idUsuario", dto.getIdUsuario() != null ? dto.getIdUsuario() : getEffectiveUserId());
            payload.put("idCuenta", dto.getIdCuenta() != null ? dto.getIdCuenta() : this.selectedAccountId);
            payload.put("symbol", dto.getNumerador());
            payload.put("operar", Boolean.TRUE.equals(dto.getOperar()));
            SHARED_REST_TEMPLATE.postForEntity(backendUrl + "/api/v1/user-qtrend/update-operar",
                    new org.springframework.http.HttpEntity<>(payload, headers), String.class);
            if (this.currentQTrendId != null && this.currentQTrendId.equals(dto.getId())) {
                this.qtrendOperar = Boolean.TRUE.equals(dto.getOperar());
            }
        } catch (Exception e) {
            log.error("Error actualizando operar fila QTREND: {}", e.getMessage());
        }
    }

    public void loadQTrendActiveCycles() {
        try {
            if (this.selectedAccountId == null) return;
            String resp = SHARED_REST_TEMPLATE.getForObject(backendUrl + "/api/v1/trades/active-summary-qtrend/" + this.selectedAccountId, String.class);
            this.qtrendActiveCycleSummaryJson = (resp != null && !resp.isEmpty()) ? resp : "[]";
        } catch (Exception e) {
            this.qtrendActiveCycleSummaryJson = "[]";
        }
    }

    public void cerrarPosicionQTrend(String symbol) {
        if (isReadOnly() || this.selectedAccountId == null) return;
        try {
            org.springframework.http.HttpHeaders headers = new org.springframework.http.HttpHeaders();
            headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);
            java.util.Map<String, Object> payload = new java.util.HashMap<>();
            if (symbol != null && !symbol.trim().isEmpty()) {
                payload.put("symbol", symbol.trim());
            }
            org.springframework.http.ResponseEntity<String> resp = OPTIMIZER_REST_TEMPLATE.postForEntity(
                    backendUrl + "/api/v1/trades/close-qtrend/" + this.selectedAccountId,
                    new org.springframework.http.HttpEntity<>(payload, headers), String.class);
            String msg = "Cierre QTREND ejecutado";
            javax.faces.application.FacesMessage.Severity sev = javax.faces.application.FacesMessage.SEVERITY_INFO;
            if (resp != null && resp.getBody() != null) {
                JsonNode root = SHARED_MAPPER.readTree(resp.getBody());
                if (root.has("message")) msg = root.path("message").asText(msg);
                if ("error".equalsIgnoreCase(root.path("status").asText(""))) {
                    sev = javax.faces.application.FacesMessage.SEVERITY_ERROR;
                }
            }
            loadUserQTrendList();
            loadQTrendActiveCycles();
            analyzeQTrendPair();
            loadQTrendRealTradesMovimientos();
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(sev, "Cierre QTREND", msg));
        } catch (Exception e) {
            log.error("Error cerrando posición QTREND: {}", e.getMessage());
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_ERROR,
                            "Error Cierre QTREND", e.getMessage()));
        }
    }

    public void cerrarPosicionQTrendPorParam() {
        if (isReadOnly() || this.selectedAccountId == null) return;
        try {
            java.util.Map<String, String> params = javax.faces.context.FacesContext.getCurrentInstance()
                    .getExternalContext().getRequestParameterMap();
            String symParam = params.get("qtCloseSymbol");
            String idParam = params.get("qtCloseIdTrade");
            org.springframework.http.HttpHeaders headers = new org.springframework.http.HttpHeaders();
            headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);
            java.util.Map<String, Object> payload = new java.util.HashMap<>();
            if (idParam != null && !idParam.trim().isEmpty()) {
                payload.put("idTrade", Integer.parseInt(idParam.trim()));
            }
            if (symParam != null && !symParam.trim().isEmpty()) {
                payload.put("symbol", symParam.trim());
            }
            org.springframework.http.ResponseEntity<String> resp = OPTIMIZER_REST_TEMPLATE.postForEntity(
                    backendUrl + "/api/v1/trades/close-qtrend/" + this.selectedAccountId,
                    new org.springframework.http.HttpEntity<>(payload, headers), String.class);
            String msg = "Cierre QTREND ejecutado";
            javax.faces.application.FacesMessage.Severity sev = javax.faces.application.FacesMessage.SEVERITY_INFO;
            if (resp != null && resp.getBody() != null) {
                JsonNode root = SHARED_MAPPER.readTree(resp.getBody());
                if (root.has("message")) msg = root.path("message").asText(msg);
                if ("error".equalsIgnoreCase(root.path("status").asText(""))) {
                    sev = javax.faces.application.FacesMessage.SEVERITY_ERROR;
                }
            }
            loadUserQTrendList();
            loadQTrendActiveCycles();
            analyzeQTrendPair();
            loadQTrendRealTradesMovimientos();
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(sev, "Cierre QTREND", msg));
        } catch (Exception e) {
            log.error("Error cerrando posición QTREND por param: {}", e.getMessage());
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_ERROR,
                            "Error Cierre QTREND", e.getMessage()));
        }
    }

    public void loadQTrendRealTradesMovimientos() {
        try {
            if (this.qtrendRealTradesStartDate == null) this.qtrendRealTradesStartDate = new java.util.Date(System.currentTimeMillis() - 7L * 24 * 3600 * 1000);
            if (this.qtrendRealTradesEndDate == null) this.qtrendRealTradesEndDate = new java.util.Date();
            String encSym = java.net.URLEncoder.encode(getSelectedQTrendPair(), "UTF-8");
            java.text.SimpleDateFormat sdf = new java.text.SimpleDateFormat("yyyy-MM-dd");
            String url = String.format("%s/api/v1/trades/movimientos/%s?pairB=%s&strategy=QTREND%s&startDate=%s&endDate=%s",
                    backendUrl, encSym, encSym,
                    this.selectedAccountId != null ? ("&idCuenta=" + this.selectedAccountId) : "",
                    sdf.format(this.qtrendRealTradesStartDate), sdf.format(this.qtrendRealTradesEndDate));
            String resp = SHARED_REST_TEMPLATE.getForObject(url, String.class);
            if (resp != null && !resp.isEmpty()) {
                JsonNode root = SHARED_MAPPER.readTree(resp);
                JsonNode sNode = root.path("summary");
                RealTradesSummaryDto sum = new RealTradesSummaryDto();
                sum.setTotalTrades(sNode.path("totalTrades").asInt(0));
                sum.setWinRate(sNode.path("winRate").asDouble(0.0));
                sum.setProfitFactor(sNode.path("profitFactor").asDouble(0.0));
                sum.setNetProfit(sNode.path("netProfit").asDouble(0.0));
                this.qtrendRealTradesSummary = sum;
                JsonNode eq = root.path("equityCurve");
                this.qtrendRealTradesEquityCurveJson = eq.isArray() ? SHARED_MAPPER.writeValueAsString(eq) : "[]";
                List<RealTradeItemDto> items = new ArrayList<>();
                JsonNode tArr = root.path("trades");
                this.qtrendRealTradesJson = (tArr != null && tArr.isArray()) ? SHARED_MAPPER.writeValueAsString(tArr) : "[]";
                int idx = 1;
                double totSz = 0.0, totComm = 0.0, totNet = 0.0;
                if (tArr != null && tArr.isArray()) {
                    for (JsonNode tn : tArr) {
                        RealTradeItemDto item = new RealTradeItemDto();
                        int entryNo = idx++;
                        item.setTradeNum(entryNo);
                        item.setCycleNum(tn.path("cycleNum").asInt(entryNo));
                        item.setIdTrade(tn.path("idTrade").asInt(0));
                        item.setTicketId(tn.path("ticketId").asText("-"));
                        item.setSymbol(tn.path("symbol").asText(getSelectedQTrendPair()));
                        item.setDirection(tn.path("direction").asText(""));
                        double sz = tn.path("size").asDouble(0.0);
                        double nPnl = tn.path("netPnl").asDouble(0.0);
                        double comm = tn.path("commission").asDouble(0.0);
                        item.setSize(sz);
                        item.setEntryPrice(tn.path("entryPrice").asDouble(0.0));
                        item.setExitPrice(tn.path("exitPrice").asDouble(0.0));
                        item.setOpenTime(tn.path("openTime").asText("-"));
                        item.setCloseTime(tn.path("closeTime").asText("-"));
                        item.setPnl(tn.path("pnl").asDouble(0.0));
                        item.setNetPnl(nPnl);
                        item.setCommission(comm);
                        item.setStatus(tn.path("status").asText("CLOSED"));
                        item.setWin(tn.path("isWin").asBoolean(nPnl >= 0));
                        totSz += sz; totComm += comm; totNet += nPnl;
                        items.add(item);
                    }
                    if (!items.isEmpty()) {
                        RealTradeItemDto totalRow = new RealTradeItemDto();
                        totalRow.setSubtotal(true);
                        totalRow.setTradeCount(items.size());
                        totalRow.setSize(totSz);
                        totalRow.setCommission(totComm);
                        totalRow.setNetPnl(totNet);
                        totalRow.setPnl(totNet + totComm);
                        items.add(totalRow);
                    }
                }
                this.qtrendRealTradesList = items;
            }
        } catch (Exception e) {
            log.error("Error en loadQTrendRealTradesMovimientos: {}", e.getMessage());
        }
    }

    // =========================================================================
    // SECCIÓN ESTRATEGIA 7: ICHIMOKU (Sentinel Kinko Hyo Cloud + Doble Kumo HTF)
    // =========================================================================
    private int activeIchimokuTabIndex = 0;
    private String activeIchimokuAccordionIndex = "0";
    private List<UserRatioDto> userIchimokuList = new ArrayList<>();
    private UserRatioDto selectedUserIchimoku;
    private boolean ichimokuExistsInDb = false;
    private Integer currentIchimokuId = null;

    private String selectedIchimokuPair = "EUR/USD";
    private String ichimokuTimeframe = "15min";
    private Integer ichimokuDaysBack = 60;
    private Integer ichimokuTenkan = 9;
    private Integer ichimokuKijun = 26;
    private Integer ichimokuSenkou = 52;
    private Integer ichimokuDisplacement = 26;
    private Double ichimokuMinRr = 1.5;
    private boolean ichimokuUsarFiltroHtf = true;
    private boolean ichimokuUsarFiltroBb = false;
    private boolean ichimokuOperar = false;
    private String ichimokuAccionCierre = "Continua";
    private String ichimokuTipoCierre = "Estructural";
    private boolean ichimokuUsarBreakEven = true;
    private boolean ichimokuUsarTSL = false;
    private Double ichimokuMultiplicadorRiesgo = 1.0;

    private String ichimokuHistoryJson = "[]";
    private String ichimokuStateJson = "{}";
    private String ichimokuActiveTradesJson = "[]";
    private String ichimokuSignalsJson = "[]";
    private String ichimokuActiveCycleSummaryJson = "[]";

    private String ichimokuRealTradesJson = "[]";
    private RealTradesSummaryDto ichimokuRealTradesSummary = new RealTradesSummaryDto();
    private String ichimokuRealTradesEquityCurveJson = "[]";
    private List<RealTradeItemDto> ichimokuRealTradesList = new ArrayList<>();
    private java.util.Date ichimokuRealTradesStartDate = new java.util.Date(System.currentTimeMillis() - 7L * 24 * 3600 * 1000);
    private java.util.Date ichimokuRealTradesEndDate = new java.util.Date();

    private String ichimokuBtTradesJson = "[]";
    private String ichimokuBtEquityCurveJson = "[]";
    private List<SignalTradeDto> ichimokuBtTradesList = new ArrayList<>();
    private SignalBacktestMetricsDto ichimokuBtMetrics = new SignalBacktestMetricsDto();
    private List<IchimokuOptimizerDto> ichimokuOptimizerList = new ArrayList<>();

    public int getActiveIchimokuTabIndex() { return activeIchimokuTabIndex; }
    public void setActiveIchimokuTabIndex(int activeIchimokuTabIndex) { this.activeIchimokuTabIndex = activeIchimokuTabIndex; }
    public String getActiveIchimokuAccordionIndex() { return activeIchimokuAccordionIndex; }
    public void setActiveIchimokuAccordionIndex(String activeIchimokuAccordionIndex) { this.activeIchimokuAccordionIndex = activeIchimokuAccordionIndex; }

    public void onIchimokuTabChange(org.primefaces.event.TabChangeEvent event) {
        if (event != null && event.getComponent() instanceof org.primefaces.component.tabview.TabView) {
            org.primefaces.component.tabview.TabView tv = (org.primefaces.component.tabview.TabView) event.getComponent();
            this.activeIchimokuTabIndex = tv.getActiveIndex();
            if (this.activeIchimokuTabIndex == 3) {
                loadIchimokuRealTradesMovimientos();
            }
        }
    }

    public void onIchimokuAccordionTabChange(org.primefaces.event.TabChangeEvent event) {
        if (event != null && event.getComponent() instanceof org.primefaces.component.accordionpanel.AccordionPanel) {
            org.primefaces.component.accordionpanel.AccordionPanel ap = (org.primefaces.component.accordionpanel.AccordionPanel) event.getComponent();
            this.activeIchimokuAccordionIndex = ap.getActiveIndex();
            if ("2".equals(this.activeIchimokuAccordionIndex)) {
                loadIchimokuActiveCycles();
            }
        }
    }

    public List<UserRatioDto> getUserIchimokuList() { return userIchimokuList; }
    public void setUserIchimokuList(List<UserRatioDto> userIchimokuList) { this.userIchimokuList = userIchimokuList; }
    public UserRatioDto getSelectedUserIchimoku() { return selectedUserIchimoku; }
    public void setSelectedUserIchimoku(UserRatioDto selectedUserIchimoku) { this.selectedUserIchimoku = selectedUserIchimoku; }
    public boolean isIchimokuExistsInDb() { return ichimokuExistsInDb; }
    public Integer getCurrentIchimokuId() { return currentIchimokuId; }

    public String getSelectedIchimokuPair() { return selectedIchimokuPair != null ? selectedIchimokuPair : "EUR/USD"; }
    public void setSelectedIchimokuPair(String p) { this.selectedIchimokuPair = p; }
    public String getIchimokuTimeframe() { return ichimokuTimeframe != null ? ichimokuTimeframe : "15min"; }
    public void setIchimokuTimeframe(String tf) { this.ichimokuTimeframe = tf; }
    public Integer getIchimokuDaysBack() { return ichimokuDaysBack != null ? ichimokuDaysBack : 60; }
    public void setIchimokuDaysBack(Integer d) { this.ichimokuDaysBack = d; }
    public Integer getIchimokuTenkan() { return ichimokuTenkan != null ? ichimokuTenkan : 9; }
    public void setIchimokuTenkan(Integer v) { this.ichimokuTenkan = v; }
    public Integer getIchimokuKijun() { return ichimokuKijun != null ? ichimokuKijun : 26; }
    public void setIchimokuKijun(Integer v) { this.ichimokuKijun = v; }
    public Integer getIchimokuSenkou() { return ichimokuSenkou != null ? ichimokuSenkou : 52; }
    public void setIchimokuSenkou(Integer v) { this.ichimokuSenkou = v; }
    public Integer getIchimokuDisplacement() { return ichimokuDisplacement != null ? ichimokuDisplacement : 26; }
    public void setIchimokuDisplacement(Integer v) { this.ichimokuDisplacement = v; }
    public Double getIchimokuMinRr() { return ichimokuMinRr != null ? ichimokuMinRr : 1.5; }
    public void setIchimokuMinRr(Double v) { this.ichimokuMinRr = v; }
    public boolean isIchimokuUsarFiltroHtf() { return ichimokuUsarFiltroHtf; }
    public void setIchimokuUsarFiltroHtf(boolean b) { this.ichimokuUsarFiltroHtf = b; }
    public boolean isIchimokuUsarFiltroBb() { return ichimokuUsarFiltroBb; }
    public void setIchimokuUsarFiltroBb(boolean b) { this.ichimokuUsarFiltroBb = b; }
    public boolean isIchimokuOperar() { return ichimokuOperar; }
    public void setIchimokuOperar(boolean b) { this.ichimokuOperar = b; }
    public boolean isIchimokuUsarBreakEven() { return ichimokuUsarBreakEven; }
    public void setIchimokuUsarBreakEven(boolean b) { this.ichimokuUsarBreakEven = b; }
    public boolean isIchimokuUsarTSL() { return ichimokuUsarTSL; }
    public void setIchimokuUsarTSL(boolean b) { this.ichimokuUsarTSL = b; }
    public Double getIchimokuMultiplicadorRiesgo() { return ichimokuMultiplicadorRiesgo != null ? ichimokuMultiplicadorRiesgo : 1.0; }
    public void setIchimokuMultiplicadorRiesgo(Double d) { this.ichimokuMultiplicadorRiesgo = d; }

    public String getIchimokuHistoryJson() { return ichimokuHistoryJson; }
    public String getIchimokuStateJson() { return ichimokuStateJson; }
    public String getIchimokuActiveTradesJson() { return ichimokuActiveTradesJson; }
    public String getIchimokuSignalsJson() { return ichimokuSignalsJson; }
    public String getIchimokuActiveCycleSummaryJson() { return ichimokuActiveCycleSummaryJson; }
    public String getIchimokuRealTradesJson() { return ichimokuRealTradesJson; }
    public RealTradesSummaryDto getIchimokuRealTradesSummary() { return ichimokuRealTradesSummary; }
    public String getIchimokuRealTradesEquityCurveJson() { return ichimokuRealTradesEquityCurveJson; }
    public List<RealTradeItemDto> getIchimokuRealTradesList() { return ichimokuRealTradesList; }
    public java.util.Date getIchimokuRealTradesStartDate() { return ichimokuRealTradesStartDate; }
    public void setIchimokuRealTradesStartDate(java.util.Date d) { this.ichimokuRealTradesStartDate = d; }
    public java.util.Date getIchimokuRealTradesEndDate() { return ichimokuRealTradesEndDate; }
    public void setIchimokuRealTradesEndDate(java.util.Date d) { this.ichimokuRealTradesEndDate = d; }
    public List<SignalTradeDto> getIchimokuBtTradesList() { return ichimokuBtTradesList; }
    public SignalBacktestMetricsDto getIchimokuBtMetrics() { return ichimokuBtMetrics; }
    public List<IchimokuOptimizerDto> getIchimokuOptimizerList() { return ichimokuOptimizerList; }

    public String getIchimokuCalibrationTabTitle() {
        return (this.currentIchimokuId != null && this.currentIchimokuId > 0)
                ? ("2. Calibración " + this.currentIchimokuId + " (" + getSelectedIchimokuPair() + ")")
                : ("2. Calibración (" + getSelectedIchimokuPair() + ")");
    }

    public void initIchimokuState() {
        try {
            loadUserIchimokuList();
            loadIchimokuActiveCycles();
            if (this.userIchimokuList != null && !this.userIchimokuList.isEmpty()) {
                onSelectUserIchimoku(this.userIchimokuList.get(0));
            } else {
                this.ichimokuExistsInDb = false;
                this.currentIchimokuId = null;
                analyzeIchimokuPair();
            }
        } catch (Exception e) {
            log.warn("Error inicializando estado ICHIMOKU: {}", e.getMessage());
        }
    }

    public void loadUserIchimokuList() {
        try {
            Integer userId = getEffectiveUserId();
            String url = backendUrl + "/api/v1/user-ichimoku/" + userId + (this.selectedAccountId != null ? ("?idCuenta=" + this.selectedAccountId) : "");
            String resp = SHARED_REST_TEMPLATE.getForObject(url, String.class);
            List<UserRatioDto> list = new ArrayList<>();
            if (resp != null && !resp.isEmpty()) {
                JsonNode root = SHARED_MAPPER.readTree(resp);
                if (root.isArray()) {
                    for (JsonNode n : root) {
                        UserRatioDto dto = new UserRatioDto();
                        dto.setId(n.path("id").asInt());
                        dto.setIdUsuario(n.path("idUsuario").asInt(userId));
                        dto.setIdCuenta(n.path("idCuenta").asInt(this.selectedAccountId != null ? this.selectedAccountId : 1));
                        dto.setNumerador(n.path("symbol").asText("EUR/USD"));
                        dto.setTemporalidad(n.path("Temporalidad").asText("15min"));
                        dto.setPeriodo(n.path("periodo").asInt(60));
                        dto.setTenkanPeriod(n.path("tenkanPeriod").asInt(9));
                        dto.setKijunPeriod(n.path("kijunPeriod").asInt(26));
                        dto.setSenkouPeriod(n.path("senkouPeriod").asInt(52));
                        dto.setDisplacement(n.path("displacement").asInt(26));
                        dto.setMinRr(n.path("minRr").asDouble(1.5));
                        dto.setUsarFiltroHtf(n.path("usarFiltroHtf").asBoolean(true));
                        dto.setUsarFiltroBb(n.path("usarFiltroBb").asBoolean(false));
                        dto.setOperar(n.path("operar").asBoolean(false));
                        dto.setUsarBreakEven(n.path("usarBreakEven").asBoolean(true));
                        dto.setUsarTSL(n.path("usarTSL").asBoolean(false));
                        dto.setMultiplicadorRiesgo(n.path("multiplicadorRiesgo").asDouble(1.0));
                        dto.setHasOpenTrades(n.path("hasOpenTrades").asBoolean(false));
                        dto.setPnlPct(n.path("pnlPct").asDouble(0.0));
                        dto.setTotalWeekMargin(n.path("totalWeekMargin").asDouble(0.0));
                        dto.setCompatible(n.path("compatible").asBoolean(true));
                        dto.setInsufficientCapital(n.path("insufficientCapital").asBoolean(false));
                        dto.setInsufficientCapitalReason(n.path("insufficientCapitalReason").asText(""));
                        dto.setLossUsdAlert(n.path("lossUsdAlert").asBoolean(false));
                        dto.setLossUsdLimit(n.path("lossUsdLimit").asDouble(0.0));
                        dto.setPorcentajePerdida(n.path("porcentajePerdida").asDouble(1.5));
                        dto.setPriorityRank(n.path("priorityRank").asInt(999999));
                        dto.setIncompatibleReason(n.path("incompatibleReason").asText(""));
                        dto.setNetProfit(n.path("netProfit").asDouble(0.0));
                        dto.setOpenPnl(n.path("openPnl").asDouble(0.0));
                        dto.setClosedTrades(n.path("closedTrades").asInt(0));
                        dto.setOpenTrades(n.path("openTrades").asInt(0));
                        dto.setWinningTrades(n.path("winningTrades").asInt(0));
                        dto.setWinRate(n.path("winRate").asDouble(0.0));
                        list.add(dto);
                    }
                }
            }
            sortSec1ByPlaDescThenAlpha(list);
            this.userIchimokuList = list;
        } catch (Exception e) {
            log.error("Error cargando userICHIMOKU: {}", e.getMessage());
            this.userIchimokuList = new ArrayList<>();
        }
    }

    public void onIchimokuRowSelect(org.primefaces.event.SelectEvent<UserRatioDto> event) {
        if (event != null && event.getObject() != null) onSelectUserIchimoku(event.getObject());
    }

    public void onSelectUserIchimoku(UserRatioDto dto) {
        if (dto == null) return;
        this.selectedUserIchimoku = dto;
        this.ichimokuExistsInDb = true;
        this.currentIchimokuId = dto.getId();
        this.selectedIchimokuPair = dto.getNumerador();
        this.ichimokuTimeframe = dto.getTemporalidad() != null ? dto.getTemporalidad() : "15min";
        this.ichimokuDaysBack = dto.getPeriodo() != null ? dto.getPeriodo() : 60;
        this.ichimokuTenkan = dto.getTenkanPeriod();
        this.ichimokuKijun = dto.getKijunPeriod();
        this.ichimokuSenkou = dto.getSenkouPeriod();
        this.ichimokuDisplacement = dto.getDisplacement();
        this.ichimokuMinRr = dto.getMinRr() != null ? dto.getMinRr() : 1.5;
        this.ichimokuUsarFiltroHtf = Boolean.TRUE.equals(dto.getUsarFiltroHtf());
        this.ichimokuUsarFiltroBb = Boolean.TRUE.equals(dto.getUsarFiltroBb());
        this.ichimokuOperar = Boolean.TRUE.equals(dto.getOperar());
        this.ichimokuUsarBreakEven = dto.getUsarBreakEven() != null ? dto.getUsarBreakEven() : true;
        this.ichimokuUsarTSL = dto.getUsarTSL() != null ? dto.getUsarTSL() : false;
        this.ichimokuMultiplicadorRiesgo = dto.getMultiplicadorRiesgo() != null ? dto.getMultiplicadorRiesgo() : 1.0;
        this.activeIchimokuAccordionIndex = "1";
        analyzeIchimokuPair();
        loadIchimokuRealTradesMovimientos();
    }

    public void onIchimokuSymbolChange() {
        try {
            Integer userId = getEffectiveUserId();
            Integer effAccId = this.selectedAccountId != null ? this.selectedAccountId : 1;
            String encSym = java.net.URLEncoder.encode(getSelectedIchimokuPair(), "UTF-8");
            String url = backendUrl + "/api/v1/user-ichimoku/buscar?idUsuario=" + userId + "&idCuenta=" + effAccId + "&symbol=" + encSym;
            String resp = SHARED_REST_TEMPLATE.getForObject(url, String.class);
            if (resp != null && !resp.isEmpty() && !"null".equalsIgnoreCase(resp.trim())) {
                JsonNode n = SHARED_MAPPER.readTree(resp);
                this.ichimokuExistsInDb = true;
                this.currentIchimokuId = n.has("id") ? n.path("id").asInt() : null;
                this.ichimokuTimeframe = n.path("Temporalidad").asText("15min");
                this.ichimokuDaysBack = n.path("periodo").asInt(60);
                this.ichimokuTenkan = n.path("tenkanPeriod").asInt(9);
                this.ichimokuKijun = n.path("kijunPeriod").asInt(26);
                this.ichimokuSenkou = n.path("senkouPeriod").asInt(52);
                this.ichimokuDisplacement = n.path("displacement").asInt(26);
                this.ichimokuMinRr = n.path("minRr").asDouble(1.5);
                this.ichimokuUsarFiltroHtf = n.path("usarFiltroHtf").asBoolean(true);
                this.ichimokuUsarFiltroBb = n.path("usarFiltroBb").asBoolean(false);
                this.ichimokuOperar = n.path("operar").asBoolean(false);
                this.ichimokuUsarBreakEven = n.path("usarBreakEven").asBoolean(true);
                this.ichimokuUsarTSL = n.path("usarTSL").asBoolean(false);
            } else {
                this.ichimokuExistsInDb = false;
                this.currentIchimokuId = null;
            }
        } catch (Exception e) {
            this.ichimokuExistsInDb = false;
            this.currentIchimokuId = null;
        }
        analyzeIchimokuPair();
        loadIchimokuRealTradesMovimientos();
    }

    private String buildIchimokuAnalysisUrl(boolean liveOnly) throws Exception {
        Integer effAccId = this.selectedAccountId != null ? this.selectedAccountId : 1;
        String encSym = java.net.URLEncoder.encode(getSelectedIchimokuPair(), "UTF-8");
        return String.format(java.util.Locale.US,
                "%s/api/v1/ichimoku/analysis/%s?timeframe=%s&days=%d%s&idCuenta=%d&multiplicadorRiesgo=%.2f&tenkanPeriod=%d&kijunPeriod=%d&senkouPeriod=%d&displacement=%d&minRr=%.2f&usarFiltroHtf=%s&usarFiltroBb=%s&usarBreakEven=%s&usarTSL=%s",
                backendUrl, encSym, getIchimokuTimeframe(), getIchimokuDaysBack(),
                liveOnly ? "&live_only=true" : "",
                effAccId, getIchimokuMultiplicadorRiesgo(),
                getIchimokuTenkan(), getIchimokuKijun(), getIchimokuSenkou(), getIchimokuDisplacement(),
                getIchimokuMinRr(), this.ichimokuUsarFiltroHtf, this.ichimokuUsarFiltroBb,
                this.ichimokuUsarBreakEven, this.ichimokuUsarTSL);
    }

    public void pollIchimokuLive() {
        if (!"ICHIMOKU".equalsIgnoreCase(this.activeStrategy)) return;
        try {
            String resp = SHARED_REST_TEMPLATE.getForObject(buildIchimokuAnalysisUrl(true), String.class);
            if (resp != null && !resp.isEmpty()) {
                JsonNode root = SHARED_MAPPER.readTree(resp);
                JsonNode hist = root.path("history");
                if (hist.isArray()) this.ichimokuHistoryJson = SHARED_MAPPER.writeValueAsString(hist);
                JsonNode cs = root.path("currentState");
                this.ichimokuStateJson = (cs != null && !cs.isMissingNode() && !cs.isNull()) ? SHARED_MAPPER.writeValueAsString(cs) : "{}";
                JsonNode at = root.path("activeTrades");
                this.ichimokuActiveTradesJson = (at.isArray() && at.size() > 0) ? SHARED_MAPPER.writeValueAsString(at) : "[]";
                JsonNode sg = root.path("signals");
                this.ichimokuSignalsJson = (sg.isArray() && sg.size() > 0) ? SHARED_MAPPER.writeValueAsString(sg) : "[]";
            }
            loadIchimokuActiveCycles();
        } catch (Exception e) {
            log.error("Error en pollIchimokuLive: {}", e.getMessage());
        }
    }

    public void analyzeIchimokuPair() {
        try {
            String resp = SHARED_REST_TEMPLATE.getForObject(buildIchimokuAnalysisUrl(false), String.class);
            if (resp != null && !resp.isEmpty()) {
                JsonNode root = SHARED_MAPPER.readTree(resp);
                JsonNode hist = root.path("history");
                this.ichimokuHistoryJson = hist.isArray() ? SHARED_MAPPER.writeValueAsString(hist) : "[]";
                JsonNode cs = root.path("currentState");
                this.ichimokuStateJson = (cs != null && !cs.isMissingNode() && !cs.isNull()) ? SHARED_MAPPER.writeValueAsString(cs) : "{}";
                JsonNode at = root.path("activeTrades");
                this.ichimokuActiveTradesJson = (at.isArray() && at.size() > 0) ? SHARED_MAPPER.writeValueAsString(at) : "[]";
                JsonNode sg = root.path("signals");
                this.ichimokuSignalsJson = (sg.isArray() && sg.size() > 0) ? SHARED_MAPPER.writeValueAsString(sg) : "[]";

                JsonNode bt = root.path("backtest");
                if (!bt.isMissingNode() && !bt.isNull()) {
                    JsonNode eq = bt.path("equityCurve");
                    this.ichimokuBtEquityCurveJson = eq.isArray() ? SHARED_MAPPER.writeValueAsString(eq) : "[]";
                    JsonNode trs = bt.path("trades");
                    this.ichimokuBtTradesJson = trs.isArray() ? SHARED_MAPPER.writeValueAsString(trs) : "[]";
                    List<SignalTradeDto> tList = new ArrayList<>();
                    if (trs.isArray()) {
                        for (JsonNode tn : trs) {
                            SignalTradeDto st = new SignalTradeDto();
                            st.setSignalType("ICHIMOKU");
                            st.setDirection(tn.path("direction").asText("LARGO"));
                            st.setEntryDate(tn.path("entryDate").asText(""));
                            st.setExitDate(tn.path("exitDate").asText(""));
                            st.setEntryPriceA(tn.path("entryPrice").asDouble(0.0));
                            st.setExitPriceA(tn.path("exitPrice").asDouble(0.0));
                            st.setPipsA(tn.path("pips").asDouble(0.0));
                            double tradePnl = tn.path("pnl").asDouble(0.0);
                            st.setPnl(tradePnl);
                            st.setIsWin(tradePnl >= 0.0);
                            st.setExitReason(tn.path("exitReason").asText(""));
                            applyStandardBtTradeFields(st, tn);
                            tList.add(st);
                        }
                    }
                    this.ichimokuBtTradesList = tList;

                    JsonNode m = bt.path("metrics");
                    SignalBacktestMetricsDto bm = new SignalBacktestMetricsDto();
                    bm.setTotalTrades(m.path("totalTrades").asInt(0));
                    bm.setWinningTrades(m.path("winningTrades").asInt(0));
                    bm.setLosingTrades(m.path("losingTrades").asInt(0));
                    bm.setWinRate(m.path("winRate").asDouble(0.0));
                    bm.setProfitFactor(m.path("profitFactor").asDouble(0.0));
                    bm.setNetProfit(m.path("netProfit").asDouble(0.0));
                    bm.setMaxDrawdown(m.path("maxDrawdownPct").asDouble(0.0));
                    applyStandardBtCapitalMetrics(bm, m, null);
                    this.ichimokuBtMetrics = bm;
                }
            }
        } catch (Exception e) {
            log.error("Error analizando ICHIMOKU {}: {}", this.selectedIchimokuPair, e.getMessage());
            this.ichimokuHistoryJson = "[]";
            this.ichimokuSignalsJson = "[]";
        }
    }

    public void optimizarIchimokuPair() {
        if (isReadOnly()) return;
        try {
            Integer effAccId = this.selectedAccountId != null ? this.selectedAccountId : 1;
            String encSym = java.net.URLEncoder.encode(getSelectedIchimokuPair(), "UTF-8");
            String url = backendUrl + "/api/v1/ichimoku/optimize/" + encSym + "?timeframe=" + getIchimokuTimeframe() + "&idCuenta=" + effAccId + "&days=" + getIchimokuDaysBack();
            org.springframework.http.HttpHeaders headers = new org.springframework.http.HttpHeaders();
            headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);
            org.springframework.http.ResponseEntity<String> resp = OPTIMIZER_REST_TEMPLATE.postForEntity(url, new org.springframework.http.HttpEntity<>("{}", headers), String.class);
            if (resp.getBody() != null) {
                JsonNode root = SHARED_MAPPER.readTree(resp.getBody());
                JsonNode opt = root.path("optimal");
                JsonNode m = root.path("metrics");
                String rec = root.path("recommendation").asText("NEUTRAL");
                if (!opt.isMissingNode() && !opt.isNull()) {
                    if (opt.has("tenkanPeriod")) this.ichimokuTenkan = opt.path("tenkanPeriod").asInt(9);
                    if (opt.has("kijunPeriod")) this.ichimokuKijun = opt.path("kijunPeriod").asInt(26);
                    if (opt.has("senkouPeriod")) this.ichimokuSenkou = opt.path("senkouPeriod").asInt(52);
                    if (opt.has("minRr")) this.ichimokuMinRr = opt.path("minRr").asDouble(1.5);
                    analyzeIchimokuPair();
                    String detail = String.format(java.util.Locale.US,
                            "Ichimoku(%d/%d/%d) | R:R %.1f:1 | WR: %.1f%% | PF: %.2f | PnL: $%.2f | %s",
                            this.ichimokuTenkan, this.ichimokuKijun, this.ichimokuSenkou,
                            this.ichimokuMinRr, m.path("winRate").asDouble(0.0), m.path("profitFactor").asDouble(0.0), m.path("netProfit").asDouble(0.0), rec);
                    javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                            new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_INFO,
                                    "Auto-Calibración ICHIMOKU Exitosa", detail));
                }
            }
        } catch (Exception e) {
            log.error("Error calibrando ICHIMOKU: {}", e.getMessage());
        }
    }

    public void optimizarTodosIchimoku() {
        if (isReadOnly()) return;
        try {
            Integer effAccId = this.selectedAccountId != null ? this.selectedAccountId : 1;
            String url = backendUrl + "/api/v1/ichimoku/optimize-all?timeframe=" + getIchimokuTimeframe() + "&idCuenta=" + effAccId + "&days=60";
            org.springframework.http.HttpHeaders headers = new org.springframework.http.HttpHeaders();
            headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);
            org.springframework.http.ResponseEntity<String> resp = OPTIMIZER_REST_TEMPLATE.postForEntity(url, new org.springframework.http.HttpEntity<>("{}", headers), String.class);
            List<IchimokuOptimizerDto> list = new ArrayList<>();
            if (resp.getBody() != null) {
                JsonNode recs = SHARED_MAPPER.readTree(resp.getBody()).path("recommendations");
                if (recs.isArray()) {
                    for (JsonNode n : recs) {
                        IchimokuOptimizerDto dto = new IchimokuOptimizerDto();
                        dto.setSymbol(n.path("symbol").asText(""));
                        dto.setRecommendation(n.path("recommendation").asText("NEUTRAL"));
                        dto.setTenkanPeriod(n.path("tenkanPeriod").asInt(9));
                        dto.setKijunPeriod(n.path("kijunPeriod").asInt(26));
                        dto.setSenkouPeriod(n.path("senkouPeriod").asInt(52));
                        dto.setMinRr(n.path("minRr").asDouble(1.5));
                        dto.setWinRate(n.path("winRate").asDouble(0.0));
                        dto.setProfitFactor(n.path("profitFactor").asDouble(0.0));
                        dto.setNetProfit(n.path("netProfit").asDouble(0.0));
                        dto.setMaxDrawdownPct(n.path("maxDrawdownPct").asDouble(0.0));
                        dto.setTotalTrades(n.path("totalTrades").asInt(0));
                        dto.setScore(n.path("score").asDouble(0.0));
                        list.add(dto);
                    }
                }
            }
            this.ichimokuOptimizerList = list;
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_INFO,
                            "Optimización ICHIMOKU Finalizada", "Se analizaron " + list.size() + " emisoras."));
        } catch (Exception e) {
            log.error("Error optimizando universo ICHIMOKU: {}", e.getMessage());
        }
    }

    public void aplicarRecomendacionIchimoku(IchimokuOptimizerDto opt) {
        if (opt == null || isReadOnly()) return;
        this.selectedIchimokuPair = opt.getSymbol();
        this.ichimokuTenkan = opt.getTenkanPeriod();
        this.ichimokuKijun = opt.getKijunPeriod();
        this.ichimokuSenkou = opt.getSenkouPeriod();
        this.ichimokuMinRr = opt.getMinRr();
        guardarIchimoku();
    }

    public void guardarIchimoku() {
        if (isReadOnly()) return;
        try {
            org.springframework.http.HttpHeaders headers = new org.springframework.http.HttpHeaders();
            headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);
            java.util.Map<String, Object> payload = new java.util.HashMap<>();
            payload.put("idUsuario", getEffectiveUserId());
            payload.put("idCuenta", this.selectedAccountId != null ? this.selectedAccountId : 1);
            payload.put("symbol", getSelectedIchimokuPair());
            payload.put("Temporalidad", getIchimokuTimeframe());
            payload.put("periodo", getIchimokuDaysBack());
            payload.put("tenkanPeriod", getIchimokuTenkan());
            payload.put("kijunPeriod", getIchimokuKijun());
            payload.put("senkouPeriod", getIchimokuSenkou());
            payload.put("displacement", getIchimokuDisplacement());
            payload.put("minRr", getIchimokuMinRr());
            payload.put("usarFiltroHtf", this.ichimokuUsarFiltroHtf);
            payload.put("usarFiltroBb", this.ichimokuUsarFiltroBb);
            payload.put("operar", this.ichimokuOperar);
            payload.put("accionCierre", this.ichimokuAccionCierre);
            payload.put("tipoCierre", this.ichimokuTipoCierre);
            payload.put("usarBreakEven", this.ichimokuUsarBreakEven);
            payload.put("usarTSL", this.ichimokuUsarTSL);
            payload.put("multiplicadorRiesgo", getIchimokuMultiplicadorRiesgo());

            SHARED_REST_TEMPLATE.postForEntity(backendUrl + "/api/v1/user-ichimoku/guardar",
                    new org.springframework.http.HttpEntity<>(payload, headers), String.class);
            this.ichimokuExistsInDb = true;
            loadUserIchimokuList();
            analyzeIchimokuPair();
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_INFO,
                            "Par ICHIMOKU Guardado", "Configuración guardada para " + getSelectedIchimokuPair()));
        } catch (Exception e) {
            log.error("Error guardando ICHIMOKU: {}", e.getMessage());
        }
    }

    public void borrarIchimoku() {
        if (isReadOnly()) return;
        try {
            org.springframework.http.HttpHeaders headers = new org.springframework.http.HttpHeaders();
            headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);
            java.util.Map<String, Object> payload = new java.util.HashMap<>();
            payload.put("idUsuario", getEffectiveUserId());
            payload.put("idCuenta", this.selectedAccountId != null ? this.selectedAccountId : 1);
            payload.put("symbol", getSelectedIchimokuPair());
            if (this.currentIchimokuId != null) payload.put("id", this.currentIchimokuId);
            SHARED_REST_TEMPLATE.postForEntity(backendUrl + "/api/v1/user-ichimoku/borrar",
                    new org.springframework.http.HttpEntity<>(payload, headers), String.class);
            this.ichimokuExistsInDb = false;
            this.currentIchimokuId = null;
            loadUserIchimokuList();
            if (!this.userIchimokuList.isEmpty()) onSelectUserIchimoku(this.userIchimokuList.get(0));
            else analyzeIchimokuPair();
        } catch (Exception e) {
            log.error("Error borrando ICHIMOKU: {}", e.getMessage());
        }
    }

    public void onIchimokuOperarToggle() {
        if (isReadOnly()) return;
        try {
            org.springframework.http.HttpHeaders headers = new org.springframework.http.HttpHeaders();
            headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);
            java.util.Map<String, Object> payload = new java.util.HashMap<>();
            payload.put("idUsuario", getEffectiveUserId());
            payload.put("idCuenta", this.selectedAccountId != null ? this.selectedAccountId : 1);
            payload.put("symbol", getSelectedIchimokuPair());
            payload.put("operar", this.ichimokuOperar);
            if (this.currentIchimokuId != null) payload.put("id", this.currentIchimokuId);
            SHARED_REST_TEMPLATE.postForEntity(backendUrl + "/api/v1/user-ichimoku/update-operar",
                    new org.springframework.http.HttpEntity<>(payload, headers), String.class);
            loadUserIchimokuList();
        } catch (Exception e) {
            log.error("Error actualizando operar ICHIMOKU: {}", e.getMessage());
        }
    }

    public void onIchimokuOperarToggle(UserRatioDto dto) {
        if (dto == null || isReadOnly()) return;
        try {
            org.springframework.http.HttpHeaders headers = new org.springframework.http.HttpHeaders();
            headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);
            java.util.Map<String, Object> payload = new java.util.HashMap<>();
            payload.put("id", dto.getId());
            payload.put("idUsuario", dto.getIdUsuario() != null ? dto.getIdUsuario() : getEffectiveUserId());
            payload.put("idCuenta", dto.getIdCuenta() != null ? dto.getIdCuenta() : this.selectedAccountId);
            payload.put("symbol", dto.getNumerador());
            payload.put("operar", Boolean.TRUE.equals(dto.getOperar()));
            SHARED_REST_TEMPLATE.postForEntity(backendUrl + "/api/v1/user-ichimoku/update-operar",
                    new org.springframework.http.HttpEntity<>(payload, headers), String.class);
            if (this.currentIchimokuId != null && this.currentIchimokuId.equals(dto.getId())) {
                this.ichimokuOperar = Boolean.TRUE.equals(dto.getOperar());
            }
        } catch (Exception e) {
            log.error("Error actualizando operar fila ICHIMOKU: {}", e.getMessage());
        }
    }

    public void loadIchimokuActiveCycles() {
        try {
            if (this.selectedAccountId == null) return;
            String resp = SHARED_REST_TEMPLATE.getForObject(backendUrl + "/api/v1/trades/active-summary-ichimoku/" + this.selectedAccountId, String.class);
            this.ichimokuActiveCycleSummaryJson = (resp != null && !resp.isEmpty()) ? resp : "[]";
        } catch (Exception e) {
            this.ichimokuActiveCycleSummaryJson = "[]";
        }
    }

    public void cerrarPosicionIchimoku(String symbol) {
        dispatchStrategyManualClose("/api/v1/trades/close-ichimoku/", "ICHIMOKU", symbol, null, () -> {
            loadUserIchimokuList();
            loadIchimokuActiveCycles();
            analyzeIchimokuPair();
            loadIchimokuRealTradesMovimientos();
        });
    }

    public void cerrarPosicionIchimokuPorParam() {
        java.util.Map<String, String> params = javax.faces.context.FacesContext.getCurrentInstance().getExternalContext().getRequestParameterMap();
        String sym = params.get("closeSymbol");
        if (sym == null || sym.trim().isEmpty()) sym = params.get("symbol");
        String idStr = params.get("closeIdTrade");
        if (idStr == null || idStr.trim().isEmpty()) idStr = params.get("idTrade");
        Integer idTr = (idStr != null && !idStr.trim().isEmpty()) ? Integer.valueOf(idStr.trim()) : null;
        if ((sym == null || sym.trim().isEmpty()) && idTr == null) {
            log.warn("Bloqueado cierre individual ICHIMOKU sin symbol ni idTrade para evitar cierre masivo.");
            return;
        }
        dispatchStrategyManualClose("/api/v1/trades/close-ichimoku/", "ICHIMOKU", sym, idTr, () -> {
            loadUserIchimokuList();
            loadIchimokuActiveCycles();
            analyzeIchimokuPair();
            loadIchimokuRealTradesMovimientos();
        });
    }

    public void loadIchimokuRealTradesMovimientos() {
        try {
            if (this.ichimokuRealTradesStartDate == null) this.ichimokuRealTradesStartDate = new java.util.Date(System.currentTimeMillis() - 7L * 24 * 3600 * 1000);
            if (this.ichimokuRealTradesEndDate == null) this.ichimokuRealTradesEndDate = new java.util.Date();
            String encSym = java.net.URLEncoder.encode(getSelectedIchimokuPair(), "UTF-8");
            java.text.SimpleDateFormat sdf = new java.text.SimpleDateFormat("yyyy-MM-dd");
            String url = String.format("%s/api/v1/trades/movimientos/%s?pairB=%s&strategy=ICHIMOKU%s&startDate=%s&endDate=%s",
                    backendUrl, encSym, encSym,
                    this.selectedAccountId != null ? ("&idCuenta=" + this.selectedAccountId) : "",
                    sdf.format(this.ichimokuRealTradesStartDate), sdf.format(this.ichimokuRealTradesEndDate));
            String resp = SHARED_REST_TEMPLATE.getForObject(url, String.class);
            if (resp != null && !resp.isEmpty()) {
                JsonNode root = SHARED_MAPPER.readTree(resp);
                JsonNode sNode = root.path("summary");
                RealTradesSummaryDto sum = new RealTradesSummaryDto();
                sum.setTotalTrades(sNode.path("totalTrades").asInt(0));
                sum.setWinRate(sNode.path("winRate").asDouble(0.0));
                sum.setProfitFactor(sNode.path("profitFactor").asDouble(0.0));
                sum.setNetProfit(sNode.path("netProfit").asDouble(0.0));
                this.ichimokuRealTradesSummary = sum;
                JsonNode eq = root.path("equityCurve");
                this.ichimokuRealTradesEquityCurveJson = eq.isArray() ? SHARED_MAPPER.writeValueAsString(eq) : "[]";
                List<RealTradeItemDto> items = new ArrayList<>();
                JsonNode tArr = root.path("trades");
                this.ichimokuRealTradesJson = (tArr != null && tArr.isArray()) ? SHARED_MAPPER.writeValueAsString(tArr) : "[]";
                int idx = 1;
                double totSz = 0.0, totComm = 0.0, totNet = 0.0;
                if (tArr != null && tArr.isArray()) {
                    for (JsonNode tn : tArr) {
                        RealTradeItemDto item = new RealTradeItemDto();
                        int entryNo = idx++;
                        item.setTradeNum(entryNo);
                        item.setCycleNum(tn.path("cycleNum").asInt(entryNo));
                        item.setIdTrade(tn.path("idTrade").asInt(0));
                        item.setTicketId(tn.path("ticketId").asText("-"));
                        item.setSymbol(tn.path("symbol").asText(getSelectedIchimokuPair()));
                        item.setDirection(tn.path("direction").asText(""));
                        double sz = tn.path("size").asDouble(0.0);
                        double nPnl = tn.path("netPnl").asDouble(0.0);
                        double comm = tn.path("commission").asDouble(0.0);
                        item.setSize(sz);
                        item.setEntryPrice(tn.path("entryPrice").asDouble(0.0));
                        item.setExitPrice(tn.path("exitPrice").asDouble(0.0));
                        item.setOpenTime(tn.path("openTime").asText("-"));
                        item.setCloseTime(tn.path("closeTime").asText("-"));
                        item.setPnl(tn.path("pnl").asDouble(0.0));
                        item.setNetPnl(nPnl);
                        item.setCommission(comm);
                        item.setStatus(tn.path("status").asText("CLOSED"));
                        item.setWin(tn.path("isWin").asBoolean(nPnl >= 0));
                        totSz += sz; totComm += comm; totNet += nPnl;
                        items.add(item);
                    }
                    if (!items.isEmpty()) {
                        RealTradeItemDto totalRow = new RealTradeItemDto();
                        totalRow.setSubtotal(true);
                        totalRow.setTradeCount(items.size());
                        totalRow.setSize(totSz);
                        totalRow.setCommission(totComm);
                        totalRow.setNetPnl(totNet);
                        totalRow.setPnl(totNet + totComm);
                        items.add(totalRow);
                    }
                }
                this.ichimokuRealTradesList = items;
            }
        } catch (Exception e) {
            log.error("Error en loadIchimokuRealTradesMovimientos: {}", e.getMessage());
        }
    }

    private static final java.util.List<String> TIME_SLOTS_15M = buildTimeSlots15m();

    private static java.util.List<String> buildTimeSlots15m() {
        java.util.List<String> list = new java.util.ArrayList<>(96);
        for (int h = 0; h < 24; h++) {
            for (int m = 0; m < 60; m += 15) {
                list.add(String.format("%02d:%02d", h, m));
            }
        }
        return java.util.Collections.unmodifiableList(list);
    }

    public java.util.List<String> getTimeSlotOptions15m() {
        return TIME_SLOTS_15M;
    }

    // ── Acciones por fila en Sección 1 (Auto Switch + Borrar Par) para las 7 Estrategias ──
    public void onOperarToggle(UserRatioDto dto) {
        if (dto == null || isReadOnly()) return;
        try {
            org.springframework.http.HttpHeaders headers = new org.springframework.http.HttpHeaders();
            headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);
            java.util.Map<String, Object> payload = new java.util.HashMap<>();
            if (dto.getId() != null) payload.put("id", dto.getId());
            payload.put("idUsuario", dto.getIdUsuario() != null ? dto.getIdUsuario() : getEffectiveUserId());
            payload.put("idCuenta", dto.getIdCuenta() != null ? dto.getIdCuenta() : this.selectedAccountId);
            payload.put("numerador", dto.getNumerador());
            payload.put("denominador", dto.getDenominador());
            payload.put("operar", Boolean.TRUE.equals(dto.getOperar()));
            SHARED_REST_TEMPLATE.postForEntity(backendUrl + "/api/v1/user-ratios/update-operar",
                    new org.springframework.http.HttpEntity<>(payload, headers), String.class);
            if (this.currentRatioId != null && this.currentRatioId.equals(dto.getId())) {
                this.operar = Boolean.TRUE.equals(dto.getOperar());
            }
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_INFO,
                            "Auto RATIO", dto.getNumerador() + " - " + dto.getDenominador() + ": " + (Boolean.TRUE.equals(dto.getOperar()) ? "ACTIVO" : "PAUSADO")));
        } catch (Exception e) {
            log.error("Error actualizando operar fila RATIO: {}", e.getMessage());
        }
    }

    public void onCartOperarToggle(UserRatioDto dto) {
        if (dto == null || isReadOnly()) return;
        try {
            org.springframework.http.HttpHeaders headers = new org.springframework.http.HttpHeaders();
            headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);
            java.util.Map<String, Object> payload = new java.util.HashMap<>();
            if (dto.getId() != null) payload.put("id", dto.getId());
            payload.put("idUsuario", dto.getIdUsuario() != null ? dto.getIdUsuario() : getEffectiveUserId());
            payload.put("idCuenta", dto.getIdCuenta() != null ? dto.getIdCuenta() : this.selectedAccountId);
            payload.put("symbol", dto.getNumerador());
            payload.put("operar", Boolean.TRUE.equals(dto.getOperar()));
            SHARED_REST_TEMPLATE.postForEntity(backendUrl + "/api/v1/user-cart/update-operar",
                    new org.springframework.http.HttpEntity<>(payload, headers), String.class);
            if (this.currentCartId != null && this.currentCartId.equals(dto.getId())) {
                this.cartOperar = Boolean.TRUE.equals(dto.getOperar());
            }
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_INFO,
                            "Auto RIDER", dto.getNumerador() + ": " + (Boolean.TRUE.equals(dto.getOperar()) ? "ACTIVO" : "PAUSADO")));
        } catch (Exception e) {
            log.error("Error actualizando operar fila RIDER: {}", e.getMessage());
        }
    }

    public void onSniperOperarToggle(UserRatioDto dto) {
        if (dto == null || isReadOnly()) return;
        try {
            org.springframework.http.HttpHeaders headers = new org.springframework.http.HttpHeaders();
            headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);
            java.util.Map<String, Object> payload = new java.util.HashMap<>();
            if (dto.getId() != null) payload.put("id", dto.getId());
            payload.put("idUsuario", dto.getIdUsuario() != null ? dto.getIdUsuario() : getEffectiveUserId());
            payload.put("idCuenta", dto.getIdCuenta() != null ? dto.getIdCuenta() : this.selectedAccountId);
            payload.put("symbol", dto.getNumerador());
            payload.put("operar", Boolean.TRUE.equals(dto.getOperar()));
            SHARED_REST_TEMPLATE.postForEntity(backendUrl + "/api/v1/user-sniper/update-operar",
                    new org.springframework.http.HttpEntity<>(payload, headers), String.class);
            if (this.currentSniperId != null && this.currentSniperId.equals(dto.getId())) {
                this.sniperOperar = Boolean.TRUE.equals(dto.getOperar());
            }
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_INFO,
                            "Auto SNIPER", dto.getNumerador() + ": " + (Boolean.TRUE.equals(dto.getOperar()) ? "ACTIVO" : "PAUSADO")));
        } catch (Exception e) {
            log.error("Error actualizando operar fila SNIPER: {}", e.getMessage());
        }
    }

    private void deleteStrategyRowCommon(UserRatioDto dto, String endpoint, String stratLabel, boolean isRatio, Runnable reloadAction) {
        if (dto == null || isReadOnly()) return;
        if (dto.isHasOpenTrades()) {
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_WARN,
                            "Operación Bloqueada", "No se puede eliminar porque tiene posiciones abiertas en curso."));
            return;
        }
        try {
            org.springframework.http.HttpHeaders headers = new org.springframework.http.HttpHeaders();
            headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);
            java.util.Map<String, Object> payload = new java.util.HashMap<>();
            if (dto.getId() != null) payload.put("id", dto.getId());
            payload.put("idUsuario", dto.getIdUsuario() != null ? dto.getIdUsuario() : getEffectiveUserId());
            payload.put("idCuenta", dto.getIdCuenta() != null ? dto.getIdCuenta() : this.selectedAccountId);
            if (isRatio) {
                payload.put("numerador", dto.getNumerador());
                payload.put("denominador", dto.getDenominador());
            } else {
                payload.put("symbol", dto.getNumerador());
            }
            SHARED_REST_TEMPLATE.postForEntity(backendUrl + endpoint,
                    new org.springframework.http.HttpEntity<>(payload, headers), String.class);
            if (reloadAction != null) reloadAction.run();
            String pairDesc = isRatio ? (dto.getNumerador() + " - " + dto.getDenominador()) : dto.getNumerador();
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_INFO,
                            "Par Eliminado (" + stratLabel + ")", "Se eliminó " + pairDesc + " (ID " + dto.getId() + ")"));
        } catch (Exception e) {
            log.error("Error eliminando fila {} (ID {}): {}", stratLabel, dto.getId(), e.getMessage());
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_ERROR,
                            "Error al Eliminar", e.getMessage()));
        }
    }

    public void borrarRatioRow(UserRatioDto dto) {
        deleteStrategyRowCommon(dto, "/api/v1/user-ratios/borrar", "RATIO", true, this::loadUserRatiosList);
    }

    public void borrarCartRow(UserRatioDto dto) {
        deleteStrategyRowCommon(dto, "/api/v1/user-cart/borrar", "RIDER", false, this::loadUserCartList);
    }

    public void borrarSniperRow(UserRatioDto dto) {
        deleteStrategyRowCommon(dto, "/api/v1/user-sniper/borrar", "SNIPER", false, this::loadUserSniperList);
    }

    public void borrarBreakoutRow(UserRatioDto dto) {
        deleteStrategyRowCommon(dto, "/api/v1/user-breakout/borrar", "BREAKOUT", false, this::loadUserBreakoutList);
    }

    public void borrarSilverBulletRow(UserRatioDto dto) {
        deleteStrategyRowCommon(dto, "/api/v1/user-silverbullet/borrar", "SILVER BULLET", false, this::loadUserSilverBulletList);
    }

    public void borrarQTrendRow(UserRatioDto dto) {
        deleteStrategyRowCommon(dto, "/api/v1/user-qtrend/borrar", "QTREND", false, this::loadUserQTrendList);
    }

    public void borrarIchimokuRow(UserRatioDto dto) {
        deleteStrategyRowCommon(dto, "/api/v1/user-ichimoku/borrar", "ICHIMOKU", false, this::loadUserIchimokuList);
    }

    // =========================================================================
    // --- MÉTRICAS COMPACTAS (WR Y RENDIMIENTO) PARA BARRA SUPERIOR SECCIÓN 2 ---
    // =========================================================================
    private SignalBacktestMetricsDto getMetricsDtoForStrategy(String strategy) {
        String s = strategy != null ? strategy.trim().toUpperCase() : "";
        switch (s) {
            case "RATIO":
            case "RATIOS": return signalBtCombinedMetrics;
            case "RIDER":
            case "CART": return cartBtMetrics;
            case "SNIPER": return sniperBtMetrics;
            case "BREAKOUT": return breakoutBtMetrics;
            case "SILVERBULLET": return silverBulletBtMetrics;
            case "QTREND": return qtrendBtMetrics;
            case "ICHIMOKU": return ichimokuBtMetrics;
            case "VWAP": return vwapBtMetrics;
            case "PATRON4H": return patron4hBtMetrics;
            case "SPEEDBOT": return speedBotBtMetrics;
            default: return null;
        }
    }

    public String getSec2WinRate(String strategy) {
        SignalBacktestMetricsDto m = getMetricsDtoForStrategy(strategy);
        if (m == null || m.getTotalTrades() == null || m.getTotalTrades() <= 0 || m.getWinRate() == null) {
            return "—";
        }
        return String.format(java.util.Locale.US, "%.1f%%", m.getWinRate());
    }

    public String getSec2WinRateColor(String strategy) {
        SignalBacktestMetricsDto m = getMetricsDtoForStrategy(strategy);
        if (m == null || m.getTotalTrades() == null || m.getTotalTrades() <= 0 || m.getWinRate() == null) {
            return "#475569";
        }
        return m.getWinRate() >= 50.0 ? "#059669" : "#dc2626";
    }

    private double computeSec2ReturnPct(SignalBacktestMetricsDto m) {
        double ret = m.getTotalReturnPct() != null ? m.getTotalReturnPct() : 0.0;
        if (Math.abs(ret) > 0.001) {
            return ret;
        }
        double pnl = m.getNetProfit() != null ? m.getNetProfit() : 0.0;
        double cap = (m.getInitialCapital() != null && m.getInitialCapital() > 0.0) ? m.getInitialCapital() : 1000.0;
        return (pnl / cap) * 100.0;
    }

    public String getSec2Return(String strategy) {
        SignalBacktestMetricsDto m = getMetricsDtoForStrategy(strategy);
        if (m == null || m.getTotalTrades() == null || m.getTotalTrades() <= 0) {
            return "—";
        }
        double ret = computeSec2ReturnPct(m);
        return String.format(java.util.Locale.US, "%s%.1f%%", ret > 0 ? "+" : "", ret);
    }

    public String getSec2ReturnColor(String strategy) {
        SignalBacktestMetricsDto m = getMetricsDtoForStrategy(strategy);
        if (m == null || m.getTotalTrades() == null || m.getTotalTrades() <= 0) {
            return "#475569";
        }
        double val = computeSec2ReturnPct(m);
        if (val > 0) return "#059669";
        if (val < 0) return "#dc2626";
        return "#475569";
    }

    // =========================================================================
    // --- MODAL RÁPIDO '+' DE SECCIÓN 1 (TODAS LAS 7 ESTRATEGIAS) ---
    // =========================================================================
    private String quickAddStrategy = "RIDER";
    private String quickAddPairA = "EUR/USD";
    private String quickAddPairB = "USD/CHF";

    public String getQuickAddStrategy() { return quickAddStrategy; }
    public void setQuickAddStrategy(String quickAddStrategy) { this.quickAddStrategy = quickAddStrategy; }
    public String getQuickAddPairA() { return quickAddPairA; }
    public void setQuickAddPairA(String quickAddPairA) { this.quickAddPairA = quickAddPairA; }
    public String getQuickAddPairB() { return quickAddPairB; }
    public void setQuickAddPairB(String quickAddPairB) { this.quickAddPairB = quickAddPairB; }
    public boolean isQuickAddRatio() { return "RATIO".equalsIgnoreCase(quickAddStrategy); }

    public String getQuickAddTitle() {
        if ("RATIO".equalsIgnoreCase(quickAddStrategy)) return "Añadir Nuevo Ratio";
        return "Añadir Nuevo Par (" + (quickAddStrategy != null ? quickAddStrategy : "") + ")";
    }

    public void abrirQuickAddPar(String strategy) {
        this.quickAddStrategy = (strategy != null && !strategy.trim().isEmpty()) ? strategy.trim().toUpperCase() : "RIDER";
        if (this.availablePairs != null && !this.availablePairs.isEmpty()) {
            this.quickAddPairA = this.availablePairs.get(0).getPairName();
            this.quickAddPairB = this.availablePairs.size() > 1 ? this.availablePairs.get(1).getPairName() : this.availablePairs.get(0).getPairName();
        }
    }

    public void confirmarQuickAddPar() {
        if (isReadOnly()) {
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_WARN,
                    "Modo Solo Lectura", "No tienes permiso para agregar pares en esta cuenta."));
            return;
        }
        try {
            Long accId = this.selectedAccountId != null ? this.selectedAccountId : 1L;
            Integer uid = (securityBean != null && securityBean.getSelectedUserId() != null)
                ? securityBean.getSelectedUserId()
                : (securityBean != null && securityBean.getIdUsuario() != null ? securityBean.getIdUsuario() : 1);
            java.util.Map<String, Object> body = new java.util.HashMap<>();
            body.put("strategy", this.quickAddStrategy);
            body.put("idUsuario", uid);
            body.put("idCuenta", accId);
            body.put("symbol", this.quickAddPairA);
            body.put("pairA", this.quickAddPairA);
            body.put("pairB", this.quickAddPairB);

            org.springframework.http.HttpHeaders headers = new org.springframework.http.HttpHeaders();
            headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);
            org.springframework.http.ResponseEntity<String> resp = SHARED_REST_TEMPLATE.postForEntity(
                backendUrl + "/api/v1/user-strategy/quick-add",
                new org.springframework.http.HttpEntity<>(body, headers),
                String.class
            );
            JsonNode node = SHARED_MAPPER.readTree(resp.getBody());
            String msg = node.path("message").asText("Par procesado correctamente.");
            String act = node.path("action").asText("");
            javax.faces.application.FacesMessage.Severity sev = "exists".equalsIgnoreCase(act)
                ? javax.faces.application.FacesMessage.SEVERITY_WARN
                : javax.faces.application.FacesMessage.SEVERITY_INFO;
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                new javax.faces.application.FacesMessage(sev, "Nuevo Par", msg));

            switch (this.quickAddStrategy.toUpperCase()) {
                case "RATIO": loadUserRatiosList(); break;
                case "RIDER":
                case "CART": loadUserCartList(); break;
                case "SNIPER": loadUserSniperList(); break;
                case "BREAKOUT": loadUserBreakoutList(); break;
                case "SILVERBULLET": loadUserSilverBulletList(); break;
                case "QTREND": loadUserQTrendList(); break;
                case "ICHIMOKU": loadUserIchimokuList(); break;
                default: break;
            }
            org.primefaces.PrimeFaces.current().executeScript("PF('quickAddParDlg').hide();");
        } catch (org.springframework.web.client.HttpStatusCodeException ex) {
            String err = ex.getResponseBodyAsString();
            try {
                JsonNode n = SHARED_MAPPER.readTree(err);
                if (n.has("detail")) err = n.path("detail").asText();
            } catch (Exception ignore) {}
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_ERROR, "Error", err));
        } catch (Exception ex) {
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_ERROR, "Error", ex.getMessage()));
        }
    }

    // =========================================================================
    // --- CALIBRACIÓN AUTOMÁTICA UNIFICADA (BOTÓN SECCIÓN 2 — 7 ESTRATEGIAS) ---
    // =========================================================================
    public boolean isCalibrateDisabled(String strategy) {
        if (isReadOnly()) return true;
        String s = strategy != null ? strategy.trim().toUpperCase() : "";
        switch (s) {
            case "RATIO":
            case "RATIOS":
                return isRatioEditBlocked() || Boolean.TRUE.equals(this.hasActiveTradesInDb);
            case "RIDER":
            case "CART":
                return isCartEditBlocked() || Boolean.TRUE.equals(this.cartHasActiveTradesInDb);
            case "SNIPER":
                if (isSniperEditBlocked()) return true;
                return hasOpenTradeInList(this.userSniperList, this.selectedSniperPair);
            case "BREAKOUT":
                return hasOpenTradeInList(this.userBreakoutList, this.selectedBreakoutPair);
            case "SILVERBULLET":
                return hasOpenTradeInList(this.userSilverBulletList, this.selectedSilverBulletPair);
            case "QTREND":
                return hasOpenTradeInList(this.userQTrendList, this.selectedQTrendPair);
            case "ICHIMOKU":
                return hasOpenTradeInList(this.userIchimokuList, this.selectedIchimokuPair);
            case "VWAP":
                return hasOpenTradeInList(this.userVwapList, this.selectedVwapPair);
            case "PATRON4H":
                return hasOpenTradeInList(this.userPatron4hList, this.selectedPatron4hPair);
            case "SPEEDBOT":
                return hasOpenTradeInList(this.userSpeedBotList, this.selectedSpeedBotPair);
            default:
                return false;
        }
    }

    private boolean hasOpenTradeInList(java.util.List<UserRatioDto> list, String pair) {
        if (list == null || pair == null || pair.trim().isEmpty()) return false;
        String target = pair.trim().toUpperCase();
        for (UserRatioDto dto : list) {
            if (dto != null && dto.getNumerador() != null && target.equals(dto.getNumerador().trim().toUpperCase())) {
                if (Boolean.TRUE.equals(dto.getHasOpenTrades())) {
                    return true;
                }
            }
        }
        return false;
    }

    public void calibrarAutoRatio() { calibrarAutoStrategy("RATIO"); }
    public void calibrarAutoCart() { calibrarAutoStrategy("RIDER"); }
    public void calibrarAutoSniper() { calibrarAutoStrategy("SNIPER"); }
    public void calibrarAutoBreakout() { calibrarAutoStrategy("BREAKOUT"); }
    public void calibrarAutoSilverBullet() { calibrarAutoStrategy("SILVERBULLET"); }
    public void calibrarAutoQTrend() { calibrarAutoStrategy("QTREND"); }
    public void calibrarAutoIchimoku() { calibrarAutoStrategy("ICHIMOKU"); }

    private void calibrarAutoStrategy(String strategy) {
        String s = strategy != null ? strategy.trim().toUpperCase() : "";
        try {
            Long accId = this.selectedAccountId != null ? this.selectedAccountId : 1L;
            java.util.Map<String, Object> body = new java.util.HashMap<>();
            body.put("idCuenta", accId);
            body.put("autoSave", !isReadOnly());

            if ("RATIO".equals(s)) {
                body.put("pairA", this.selectedPair);
                body.put("pairB", this.selectedPair2);
                body.put("days", this.daysBack > 0 ? this.daysBack : 180);
                if (this.selectedUserRatio != null && this.selectedUserRatio.getId() != null) {
                    body.put("recordId", this.selectedUserRatio.getId());
                }
            } else if ("RIDER".equals(s)) {
                body.put("symbol", this.selectedCartPair);
                body.put("days", this.cartDaysBack > 0 ? this.cartDaysBack : 180);
                body.put("horaInicio", this.cartHoraInicio);
                body.put("horaFin", this.cartHoraFin);
                if (this.selectedUserCart != null && this.selectedUserCart.getId() != null) {
                    body.put("recordId", this.selectedUserCart.getId());
                }
            } else if ("SNIPER".equals(s)) {
                body.put("symbol", this.selectedSniperPair);
                body.put("days", this.sniperDaysBack > 0 ? this.sniperDaysBack : 60);
                body.put("horaInicio", this.sniperHoraInicio);
                body.put("horaFin", this.sniperHoraFin);
                if (this.selectedUserSniper != null && this.selectedUserSniper.getId() != null) {
                    body.put("recordId", this.selectedUserSniper.getId());
                }
            } else if ("BREAKOUT".equals(s)) {
                body.put("symbol", this.selectedBreakoutPair);
                body.put("days", this.breakoutDaysBack > 0 ? this.breakoutDaysBack : 60);
                if (this.selectedUserBreakout != null && this.selectedUserBreakout.getId() != null) {
                    body.put("recordId", this.selectedUserBreakout.getId());
                }
            } else if ("SILVERBULLET".equals(s)) {
                body.put("symbol", this.selectedSilverBulletPair);
                body.put("days", this.silverBulletDaysBack > 0 ? this.silverBulletDaysBack : 60);
                if (this.selectedUserSilverBullet != null && this.selectedUserSilverBullet.getId() != null) {
                    body.put("recordId", this.selectedUserSilverBullet.getId());
                }
            } else if ("QTREND".equals(s)) {
                body.put("symbol", this.selectedQTrendPair);
                body.put("days", this.qtrendDaysBack > 0 ? this.qtrendDaysBack : 60);
                if (this.selectedUserQTrend != null && this.selectedUserQTrend.getId() != null) {
                    body.put("recordId", this.selectedUserQTrend.getId());
                }
            } else if ("ICHIMOKU".equals(s)) {
                body.put("symbol", this.selectedIchimokuPair);
                body.put("days", this.ichimokuDaysBack > 0 ? this.ichimokuDaysBack : 60);
                if (this.selectedUserIchimoku != null && this.selectedUserIchimoku.getId() != null) {
                    body.put("recordId", this.selectedUserIchimoku.getId());
                }
            } else if ("VWAP".equals(s)) {
                body.put("symbol", this.selectedVwapPair);
                body.put("days", this.vwapDaysBack > 0 ? this.vwapDaysBack : 60);
                if (this.selectedUserVwap != null && this.selectedUserVwap.getId() != null) {
                    body.put("recordId", this.selectedUserVwap.getId());
                }
            } else if ("PATRON4H".equals(s)) {
                body.put("symbol", this.selectedPatron4hPair);
                body.put("days", this.patron4hDaysBack > 0 ? this.patron4hDaysBack : 60);
                if (this.selectedUserPatron4h != null && this.selectedUserPatron4h.getId() != null) {
                    body.put("recordId", this.selectedUserPatron4h.getId());
                }
            } else if ("SPEEDBOT".equals(s)) {
                body.put("symbol", this.selectedSpeedBotPair);
                body.put("days", this.speedBotDaysBack > 0 ? this.speedBotDaysBack : 60);
                if (this.selectedUserSpeedBot != null && this.selectedUserSpeedBot.getId() != null) {
                    body.put("recordId", this.selectedUserSpeedBot.getId());
                }
            }

            org.springframework.http.HttpHeaders headers = new org.springframework.http.HttpHeaders();
            headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);
            org.springframework.http.ResponseEntity<String> resp = OPTIMIZER_REST_TEMPLATE.postForEntity(
                backendUrl + "/api/v1/calibrate/" + s,
                new org.springframework.http.HttpEntity<>(body, headers),
                String.class
            );
            JsonNode root = SHARED_MAPPER.readTree(resp.getBody());
            if (!"success".equalsIgnoreCase(root.path("status").asText())) {
                javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                    new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_WARN,
                        "Calibración " + s, root.path("message").asText("No se encontraron combinaciones óptimas.")));
                return;
            }

            JsonNode bp = root.path("bestParams");
            JsonNode mt = root.path("metrics");
            boolean savedToDb = root.path("savedToDb").asBoolean(false);
            boolean blockedOpen = root.path("blockedByOpenTrade").asBoolean(false);
            int testedCount = root.path("testedCount").asInt(0);

            if ("RATIO".equals(s)) {
                if (bp.has("temporalidad")) this.timeframe = bp.path("temporalidad").asText(this.timeframe);
                if (bp.has("tipoEntrada")) this.tipoEntrada = bp.path("tipoEntrada").asText(this.tipoEntrada);
                if (bp.has("tipoCierre")) this.tipoCierre = bp.path("tipoCierre").asText(this.tipoCierre);
                if (bp.has("umbralDiferencia")) this.umbralDiferencia = bp.path("umbralDiferencia").asDouble(this.umbralDiferencia);
                if (bp.has("salirBreakeven")) this.salirBreakeven = bp.path("salirBreakeven").asBoolean(this.salirBreakeven);
                if (bp.has("usarTSL")) this.ratioUsarTSL = bp.path("usarTSL").asBoolean(this.ratioUsarTSL);
                analyzePair();
                if (savedToDb) loadUserRatiosList();
            } else if ("RIDER".equals(s)) {
                if (bp.has("temporalidad")) this.cartTimeframe = bp.path("temporalidad").asText(this.cartTimeframe);
                if (bp.has("periodo")) this.cartDaysBack = bp.path("periodo").asInt(this.cartDaysBack);
                if (bp.has("carWindow")) this.cartCarWindow = bp.path("carWindow").asInt(this.cartCarWindow);
                if (bp.has("emaSugerida")) this.cartEmaSugerida = bp.path("emaSugerida").asInt(this.cartEmaSugerida);
                if (bp.has("carMultiplier")) this.cartCarMultiplier = bp.path("carMultiplier").asDouble(this.cartCarMultiplier);
                if (bp.has("salirBreakeven")) this.cartSalirBreakeven = bp.path("salirBreakeven").asBoolean(this.cartSalirBreakeven);
                if (bp.has("usarTSL")) this.cartUsarTSL = bp.path("usarTSL").asBoolean(this.cartUsarTSL);
                if (bp.has("filtroHorario")) this.cartFiltroHorario = bp.path("filtroHorario").asBoolean(this.cartFiltroHorario);
                if (bp.has("esperarCierreVela")) this.cartEsperarCierreVela = bp.path("esperarCierreVela").asBoolean(this.cartEsperarCierreVela);
                analyzeCartPair();
                if (savedToDb) loadUserCartList();
            } else if ("SNIPER".equals(s)) {
                if (bp.has("temporalidad")) this.sniperTimeframe = bp.path("temporalidad").asText(this.sniperTimeframe);
                if (bp.has("periodo")) this.sniperDaysBack = bp.path("periodo").asInt(this.sniperDaysBack);
                if (bp.has("minConfidence")) this.sniperMinConfidence = bp.path("minConfidence").asDouble(this.sniperMinConfidence);
                if (bp.has("minRr")) this.sniperMinRr = bp.path("minRr").asDouble(this.sniperMinRr);
                if (bp.has("maxRr")) this.sniperMaxRr = bp.path("maxRr").asDouble(this.sniperMaxRr);
                if (bp.has("usarBreakEven")) this.sniperUsarBreakEven = bp.path("usarBreakEven").asBoolean(this.sniperUsarBreakEven);
                if (bp.has("usarTSL")) this.sniperUsarTSL = bp.path("usarTSL").asBoolean(this.sniperUsarTSL);
                if (bp.has("filtroHorario")) this.sniperFiltroHorario = bp.path("filtroHorario").asBoolean(this.sniperFiltroHorario);
                analyzeSniperPair();
                if (savedToDb) loadUserSniperList();
            } else if ("BREAKOUT".equals(s)) {
                if (bp.has("temporalidad")) this.breakoutTimeframe = bp.path("temporalidad").asText(this.breakoutTimeframe);
                if (bp.has("sesion")) this.breakoutSesion = bp.path("sesion").asText(this.breakoutSesion);
                if (bp.has("horaInicio")) this.breakoutHoraInicio = bp.path("horaInicio").asText(this.breakoutHoraInicio);
                if (bp.has("duracionRangoMin")) this.breakoutDuracionRangoMin = bp.path("duracionRangoMin").asInt(this.breakoutDuracionRangoMin);
                if (bp.has("horaFin")) this.breakoutHoraFin = bp.path("horaFin").asText(this.breakoutHoraFin);
                if (bp.has("minRr")) this.breakoutMinRr = bp.path("minRr").asDouble(this.breakoutMinRr);
                if (bp.has("usarEma200")) this.breakoutUsarEma200 = bp.path("usarEma200").asBoolean(this.breakoutUsarEma200);
                if (bp.has("usarImpulseMacd")) this.breakoutUsarImpulseMacd = bp.path("usarImpulseMacd").asBoolean(this.breakoutUsarImpulseMacd);
                if (bp.has("modoEntrada")) this.breakoutModoEntrada = bp.path("modoEntrada").asText(this.breakoutModoEntrada);
                analyzeBreakoutPair();
                if (savedToDb) loadUserBreakoutList();
            } else if ("SILVERBULLET".equals(s)) {
                if (bp.has("temporalidad")) this.silverBulletTimeframe = bp.path("temporalidad").asText(this.silverBulletTimeframe);
                if (bp.has("ventana")) this.silverBulletVentana = bp.path("ventana").asText(this.silverBulletVentana);
                if (bp.has("modoEntrada")) this.silverBulletModoEntrada = bp.path("modoEntrada").asText(this.silverBulletModoEntrada);
                if (bp.has("fvgMinPct")) this.silverBulletFvgMinPct = bp.path("fvgMinPct").asDouble(this.silverBulletFvgMinPct);
                if (bp.has("minAdx")) this.silverBulletMinAdx = bp.path("minAdx").asDouble(this.silverBulletMinAdx);
                if (bp.has("minRr")) this.silverBulletMinRr = bp.path("minRr").asDouble(this.silverBulletMinRr);
                if (bp.has("maxRr")) this.silverBulletMaxRr = bp.path("maxRr").asDouble(this.silverBulletMaxRr);
                if (bp.has("usarFiltroHtf")) this.silverBulletUsarFiltroHtf = bp.path("usarFiltroHtf").asBoolean(this.silverBulletUsarFiltroHtf);
                if (bp.has("usarBreakEven")) this.silverBulletUsarBreakEven = bp.path("usarBreakEven").asBoolean(this.silverBulletUsarBreakEven);
                analyzeSilverBulletPair();
                if (savedToDb) loadUserSilverBulletList();
            } else if ("QTREND".equals(s)) {
                if (bp.has("temporalidad")) this.qtrendTimeframe = bp.path("temporalidad").asText(this.qtrendTimeframe);
                if (bp.has("supertrendPeriod")) this.qtrendSupertrendPeriod = bp.path("supertrendPeriod").asInt(this.qtrendSupertrendPeriod);
                if (bp.has("supertrendMultiplier")) this.qtrendSupertrendMultiplier = bp.path("supertrendMultiplier").asDouble(this.qtrendSupertrendMultiplier);
                if (bp.has("qtrendFast")) this.qtrendFast = bp.path("qtrendFast").asInt(this.qtrendFast);
                if (bp.has("qtrendSlow")) this.qtrendSlow = bp.path("qtrendSlow").asInt(this.qtrendSlow);
                if (bp.has("minRr")) this.qtrendMinRr = bp.path("minRr").asDouble(this.qtrendMinRr);
                if (bp.has("usarFiltroAtr")) this.qtrendUsarFiltroAtr = bp.path("usarFiltroAtr").asBoolean(this.qtrendUsarFiltroAtr);
                if (bp.has("usarBreakEven")) this.qtrendUsarBreakEven = bp.path("usarBreakEven").asBoolean(this.qtrendUsarBreakEven);
                analyzeQTrendPair();
                if (savedToDb) loadUserQTrendList();
            } else if ("ICHIMOKU".equals(s)) {
                if (bp.has("temporalidad")) this.ichimokuTimeframe = bp.path("temporalidad").asText(this.ichimokuTimeframe);
                if (bp.has("tenkanPeriod")) this.ichimokuTenkan = bp.path("tenkanPeriod").asInt(this.ichimokuTenkan);
                if (bp.has("kijunPeriod")) this.ichimokuKijun = bp.path("kijunPeriod").asInt(this.ichimokuKijun);
                if (bp.has("senkouPeriod")) this.ichimokuSenkou = bp.path("senkouPeriod").asInt(this.ichimokuSenkou);
                if (bp.has("minRr")) this.ichimokuMinRr = bp.path("minRr").asDouble(this.ichimokuMinRr);
                if (bp.has("usarFiltroHtf")) this.ichimokuUsarFiltroHtf = bp.path("usarFiltroHtf").asBoolean(this.ichimokuUsarFiltroHtf);
                if (bp.has("usarFiltroBb")) this.ichimokuUsarFiltroBb = bp.path("usarFiltroBb").asBoolean(this.ichimokuUsarFiltroBb);
                if (bp.has("usarBreakEven")) this.ichimokuUsarBreakEven = bp.path("usarBreakEven").asBoolean(this.ichimokuUsarBreakEven);
                if (bp.has("usarTSL")) this.ichimokuUsarTSL = bp.path("usarTSL").asBoolean(this.ichimokuUsarTSL);
                analyzeIchimokuPair();
                if (savedToDb) loadUserIchimokuList();
            } else if ("VWAP".equals(s)) {
                if (bp.has("temporalidad")) this.vwapTimeframe = bp.path("temporalidad").asText(this.vwapTimeframe);
                if (bp.has("periodo")) this.vwapDaysBack = bp.path("periodo").asInt(this.vwapDaysBack);
                if (bp.has("emaFast")) this.vwapEmaFast = bp.path("emaFast").asInt(this.vwapEmaFast);
                if (bp.has("emaSlow")) this.vwapEmaSlow = bp.path("emaSlow").asInt(this.vwapEmaSlow);
                if (bp.has("adxPeriod")) this.vwapAdxPeriod = bp.path("adxPeriod").asInt(this.vwapAdxPeriod);
                if (bp.has("minAdx")) this.vwapMinAdx = bp.path("minAdx").asDouble(this.vwapMinAdx);
                if (bp.has("minRr")) this.vwapMinRr = bp.path("minRr").asDouble(this.vwapMinRr);
                if (bp.has("maxCrossAge")) this.vwapMaxCrossAge = bp.path("maxCrossAge").asInt(this.vwapMaxCrossAge);
                if (bp.has("usarBreakEven")) this.vwapUsarBreakEven = bp.path("usarBreakEven").asBoolean(this.vwapUsarBreakEven);
                if (bp.has("usarTSL")) this.vwapUsarTSL = bp.path("usarTSL").asBoolean(this.vwapUsarTSL);
                analyzeVwapPair();
                if (savedToDb) loadUserVwapList();
            } else if ("PATRON4H".equals(s)) {
                if (bp.has("temporalidad")) this.patron4hTimeframe = bp.path("temporalidad").asText(this.patron4hTimeframe);
                if (bp.has("periodo")) this.patron4hDaysBack = bp.path("periodo").asInt(this.patron4hDaysBack);
                if (bp.has("fvgMinPct")) this.patron4hFvgMinPct = bp.path("fvgMinPct").asDouble(this.patron4hFvgMinPct);
                if (bp.has("displacementPct")) this.patron4hDisplacementPct = bp.path("displacementPct").asDouble(this.patron4hDisplacementPct);
                if (bp.has("atrMult")) this.patron4hAtrMult = bp.path("atrMult").asDouble(this.patron4hAtrMult);
                if (bp.has("minRr")) this.patron4hMinRr = bp.path("minRr").asDouble(this.patron4hMinRr);
                if (bp.has("usarBreakEven")) this.patron4hUsarBreakEven = bp.path("usarBreakEven").asBoolean(this.patron4hUsarBreakEven);
                if (bp.has("usarTSL")) this.patron4hUsarTSL = bp.path("usarTSL").asBoolean(this.patron4hUsarTSL);
                analyzePatron4hPair();
                if (savedToDb) loadUserPatron4hList();
            } else if ("SPEEDBOT".equals(s)) {
                if (bp.has("temporalidad")) this.speedBotTimeframe = bp.path("temporalidad").asText(this.speedBotTimeframe);
                if (bp.has("periodo")) this.speedBotDaysBack = bp.path("periodo").asInt(this.speedBotDaysBack);
                if (bp.has("atrMult")) this.speedBotAtrMult = bp.path("atrMult").asDouble(this.speedBotAtrMult);
                if (bp.has("bodyRatio")) this.speedBotBodyRatio = bp.path("bodyRatio").asDouble(this.speedBotBodyRatio);
                if (bp.has("confirmRatio")) this.speedBotConfirmRatio = bp.path("confirmRatio").asDouble(this.speedBotConfirmRatio);
                if (bp.has("minRr")) this.speedBotMinRr = bp.path("minRr").asDouble(this.speedBotMinRr);
                if (bp.has("usarBreakEven")) this.speedBotUsarBreakEven = bp.path("usarBreakEven").asBoolean(this.speedBotUsarBreakEven);
                if (bp.has("usarTSL")) this.speedBotUsarTSL = bp.path("usarTSL").asBoolean(this.speedBotUsarTSL);
                analyzeSpeedBotPair();
                if (savedToDb) loadUserSpeedBotList();
            }

            String saveNote = savedToDb ? "Guardado automáticamente en BD."
                : (blockedOpen ? "Mostrado en pantalla (no guardado en BD porque tiene posición abierta)." : "Aplicado en pantalla.");
            String detail = String.format(java.util.Locale.US,
                "TF=%s | PnL=$%,.2f | WR=%.1f%% | Trades=%d (%d combos evaluados). %s",
                bp.path("temporalidad").asText("-"),
                mt.path("netProfit").asDouble(0.0),
                mt.path("winRate").asDouble(0.0),
                mt.path("totalTrades").asInt(0),
                testedCount,
                saveNote
            );
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_INFO,
                    "Calibración Óptima " + s, detail));
        } catch (Exception ex) {
            log.error("Error en calibrarAutoStrategy({}): {}", s, ex.getMessage(), ex);
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_ERROR,
                    "Error en Calibración", ex.getMessage()));
        }
    }


    // =========================================================================
    // ESTRATEGIA 8: VWAP (EMA 9/21 + VWAP de Sesión + ADX Momentum)
    // =========================================================================
    private List<UserRatioDto> userVwapList = new ArrayList<>();
    private UserRatioDto selectedUserVwap;
    private Integer currentVwapId;
    private boolean vwapExistsInDb = false;
    private String selectedVwapPair = "AMD";
    private String vwapTimeframe = "15min";
    private int vwapDaysBack = 60;
    private int vwapEmaFast = 9;
    private int vwapEmaSlow = 21;
    private int vwapAdxPeriod = 14;
    private double vwapMinAdx = 20.0;
    private double vwapMinRr = 2.0;
    private int vwapMaxCrossAge = 12;
    private boolean vwapOperar = false;
    private boolean vwapUsarBreakEven = true;
    private boolean vwapUsarTSL = false;
    private String vwapAccionCierre = "Continua";
    private String vwapTipoCierre = "Estructural";
    private String vwapAccordionActiveIndex = "0,1";
    private String vwapHistoryJson = "[]";
    private String vwapStateJson = "{}";
    private String vwapSignalsJson = "[]";
    private String vwapActiveTradesJson = "[]";
    private String vwapRealTradesJson = "[]";
    private List<SignalTradeDto> vwapBtTradesList = new ArrayList<>();
    private SignalBacktestMetricsDto vwapBtMetrics = new SignalBacktestMetricsDto();

    public List<UserRatioDto> getUserVwapList() { return userVwapList; }
    public void setUserVwapList(List<UserRatioDto> userVwapList) { this.userVwapList = userVwapList; }
    public UserRatioDto getSelectedUserVwap() { return selectedUserVwap; }
    public void setSelectedUserVwap(UserRatioDto selectedUserVwap) { this.selectedUserVwap = selectedUserVwap; }
    public Integer getCurrentVwapId() { return currentVwapId; }
    public boolean isVwapExistsInDb() { return vwapExistsInDb; }
    public String getSelectedVwapPair() { return selectedVwapPair; }
    public void setSelectedVwapPair(String selectedVwapPair) { this.selectedVwapPair = selectedVwapPair; }
    public String getVwapTimeframe() { return vwapTimeframe; }
    public void setVwapTimeframe(String vwapTimeframe) { this.vwapTimeframe = vwapTimeframe; }
    public int getVwapDaysBack() { return vwapDaysBack; }
    public void setVwapDaysBack(int vwapDaysBack) { this.vwapDaysBack = vwapDaysBack; }
    public int getVwapEmaFast() { return vwapEmaFast; }
    public void setVwapEmaFast(int vwapEmaFast) { this.vwapEmaFast = vwapEmaFast; }
    public int getVwapEmaSlow() { return vwapEmaSlow; }
    public void setVwapEmaSlow(int vwapEmaSlow) { this.vwapEmaSlow = vwapEmaSlow; }
    public int getVwapAdxPeriod() { return vwapAdxPeriod; }
    public void setVwapAdxPeriod(int vwapAdxPeriod) { this.vwapAdxPeriod = vwapAdxPeriod; }
    public double getVwapMinAdx() { return vwapMinAdx; }
    public void setVwapMinAdx(double vwapMinAdx) { this.vwapMinAdx = vwapMinAdx; }
    public double getVwapMinRr() { return vwapMinRr; }
    public void setVwapMinRr(double vwapMinRr) { this.vwapMinRr = vwapMinRr; }
    public int getVwapMaxCrossAge() { return vwapMaxCrossAge; }
    public void setVwapMaxCrossAge(int vwapMaxCrossAge) { this.vwapMaxCrossAge = vwapMaxCrossAge; }
    public boolean isVwapOperar() { return vwapOperar; }
    public void setVwapOperar(boolean vwapOperar) { this.vwapOperar = vwapOperar; }
    public boolean isVwapUsarBreakEven() { return vwapUsarBreakEven; }
    public void setVwapUsarBreakEven(boolean vwapUsarBreakEven) { this.vwapUsarBreakEven = vwapUsarBreakEven; }
    public boolean isVwapUsarTSL() { return vwapUsarTSL; }
    public void setVwapUsarTSL(boolean vwapUsarTSL) { this.vwapUsarTSL = vwapUsarTSL; }
    public String getVwapAccionCierre() { return vwapAccionCierre; }
    public void setVwapAccionCierre(String vwapAccionCierre) { this.vwapAccionCierre = vwapAccionCierre; }
    public String getVwapTipoCierre() { return vwapTipoCierre; }
    public void setVwapTipoCierre(String vwapTipoCierre) { this.vwapTipoCierre = vwapTipoCierre; }
    public String getVwapAccordionActiveIndex() { return vwapAccordionActiveIndex; }
    public void setVwapAccordionActiveIndex(String vwapAccordionActiveIndex) { this.vwapAccordionActiveIndex = vwapAccordionActiveIndex; }
    public String getVwapHistoryJson() { return vwapHistoryJson; }
    public String getVwapStateJson() { return vwapStateJson; }
    public String getVwapSignalsJson() { return vwapSignalsJson; }
    public String getVwapActiveTradesJson() { return vwapActiveTradesJson; }
    public String getVwapRealTradesJson() { return vwapRealTradesJson; }
    public List<SignalTradeDto> getVwapBtTradesList() { return vwapBtTradesList; }
    public SignalBacktestMetricsDto getVwapBtMetrics() { return vwapBtMetrics; }

    public boolean isVwapHasActivePosition() {
        if (this.selectedVwapPair == null || this.selectedVwapPair.trim().isEmpty()) return false;
        if (this.userVwapList != null) {
            String cleanSel = this.selectedVwapPair.replace("/", "").replace("_", "").trim().toUpperCase();
            for (UserRatioDto dto : this.userVwapList) {
                if (dto != null && dto.getNumerador() != null) {
                    String cs = dto.getNumerador().replace("/", "").replace("_", "").trim().toUpperCase();
                    if (cleanSel.equals(cs) && dto.getOpenTrades() > 0) return true;
                }
            }
        }
        return false;
    }

    public void initVwapState() {
        if (this.selectedAccountId == null || this.userAccountsCombo == null || this.userAccountsCombo.isEmpty()) {
            loadUserAccounts();
        }
        this.activeVwapAccordionIndex = "0";
        loadUserVwapList();
        if (this.userVwapList != null && !this.userVwapList.isEmpty()) {
            UserRatioDto target = this.userVwapList.get(0);
            if (this.selectedVwapPair != null) {
                for (UserRatioDto d : this.userVwapList) {
                    if (this.selectedVwapPair.equalsIgnoreCase(d.getNumerador())) { target = d; break; }
                }
            }
            applyVwapDtoToForm(target);
        }
        loadVwapActiveCycles();
        analyzeVwapPair();
    }

    private void applyVwapDtoToForm(UserRatioDto dto) {
        if (dto == null) return;
        this.selectedUserVwap = dto;
        this.currentVwapId = dto.getId();
        this.vwapExistsInDb = true;
        this.selectedVwapPair = dto.getNumerador();
        this.vwapTimeframe = dto.getTemporalidad() != null ? dto.getTemporalidad() : "15min";
        this.vwapDaysBack = dto.getPeriodo() != null && dto.getPeriodo() > 0 ? dto.getPeriodo() : 60;
        this.vwapEmaFast = dto.getEmaFast();
        this.vwapEmaSlow = dto.getEmaSlow();
        this.vwapAdxPeriod = dto.getAdxPeriod();
        this.vwapMinAdx = dto.getMinAdx();
        this.vwapMinRr = dto.getMinRr() != null ? dto.getMinRr() : 2.0;
        this.vwapMaxCrossAge = dto.getMaxCrossAge();
        this.vwapOperar = Boolean.TRUE.equals(dto.getOperar());
        this.vwapUsarBreakEven = Boolean.TRUE.equals(dto.getUsarBreakEven());
        this.vwapUsarTSL = Boolean.TRUE.equals(dto.getUsarTSL());
        this.vwapAccionCierre = dto.getAccionCierre() != null ? dto.getAccionCierre() : "Continua";
        this.vwapTipoCierre = dto.getTipoCierre() != null ? dto.getTipoCierre() : "Estructural";
    }

    public void loadUserVwapList() {
        try {
            Integer userId = getEffectiveUserId();
            Integer effAccId = this.selectedAccountId;
            if (userId == null || effAccId == null) return;
            String url = backendUrl + "/api/v1/user-vwap/" + userId + "?idCuenta=" + effAccId;
            String resp = SHARED_REST_TEMPLATE.getForObject(url, String.class);
            List<UserRatioDto> list = new ArrayList<>();
            if (resp != null && !resp.isEmpty()) {
                JsonNode arr = SHARED_MAPPER.readTree(resp);
                if (arr.isArray()) {
                    for (JsonNode n : arr) {
                        UserRatioDto dto = new UserRatioDto();
                        dto.setId(n.path("id").asInt());
                        dto.setNumerador(n.path("symbol").asText(""));
                        dto.setTemporalidad(n.path("temporalidad").asText("15min"));
                        dto.setPeriodo(n.path("periodo").asInt(60));
                        dto.setEmaFast(n.path("emaFast").asInt(9));
                        dto.setEmaSlow(n.path("emaSlow").asInt(21));
                        dto.setAdxPeriod(n.path("adxPeriod").asInt(14));
                        dto.setMinAdx(n.path("minAdx").asDouble(20.0));
                        dto.setMinRr(n.path("minRr").asDouble(2.0));
                        dto.setMaxCrossAge(n.path("maxCrossAge").asInt(12));
                        dto.setOperar(n.path("operar").asBoolean(false));
                        dto.setUsarBreakEven(n.path("usarBreakEven").asBoolean(true));
                        dto.setUsarTSL(n.path("usarTSL").asBoolean(false));
                        dto.setAccionCierre(n.path("accionCierre").asText("Continua"));
                        dto.setTipoCierre(n.path("tipoCierre").asText("Estructural"));
                        dto.setOrigen(n.path("origen").asText("MANUAL"));
                        dto.setEstadoRecomendacion(n.path("estadoRecomendacion").asText("MANUAL"));
                        dto.setOpenTrades(n.path("openTrades").asInt(0));
                        dto.setClosedTrades(n.path("closedTrades").asInt(0));
                        dto.setWinningTrades(n.path("winningTrades").asInt(0));
                        dto.setWinRate(n.path("winRate").asDouble(0.0));
                        dto.setNetProfit(n.path("netProfit").asDouble(0.0));
                        dto.setTotalWeekMargin(n.path("totalWeekMargin").asDouble(0.0));
                        dto.setPnlPct(n.path("pnlPct").asDouble(0.0));
                        dto.setCompatible(n.path("compatible").asBoolean(true));
                        dto.setInsufficientCapital(n.path("insufficientCapital").asBoolean(false));
                        dto.setInsufficientCapitalReason(n.path("insufficientCapitalReason").asText(""));
                        dto.setLossUsdAlert(n.path("lossUsdAlert").asBoolean(false));
                        dto.setLossUsdLimit(n.path("lossUsdLimit").asDouble(0.0));
                        dto.setPorcentajePerdida(n.path("porcentajePerdida").asDouble(1.5));
                        dto.setPriorityRank(n.path("priorityRank").asInt(999999));
                        dto.setIncompatibleReason(n.path("incompatibleReason").asText(""));
                        list.add(dto);
                    }
                }
            }
            sortSec1ByPlaDescThenAlpha(list);
            this.userVwapList = list;
        } catch (Exception e) {
            log.warn("Error cargando lista userVWAP: {}", e.getMessage());
        }
    }

    public void loadVwapActiveCycles() {
        try {
            if (this.selectedAccountId == null) return;
            String url = backendUrl + "/api/v1/trades/active-summary-vwap/" + this.selectedAccountId;
            String resp = SHARED_REST_TEMPLATE.getForObject(url, String.class);
            this.vwapActiveTradesJson = (resp != null && !resp.isEmpty()) ? resp : "[]";
        } catch (Exception e) {
            this.vwapActiveTradesJson = "[]";
        }
    }

    public void pollVwapLive() {
        if (!"VWAP".equals(this.activeStrategy)) return;
        loadVwapActiveCycles();
    }

    public void onVwapRowSelect(org.primefaces.event.SelectEvent<UserRatioDto> event) {
        if (event != null && event.getObject() != null) {
            applyVwapDtoToForm(event.getObject());
            analyzeVwapPair();
        }
    }

    public void onVwapSymbolChange() {
        this.vwapExistsInDb = false;
        this.currentVwapId = null;
        if (this.userVwapList != null && this.selectedVwapPair != null) {
            for (UserRatioDto d : this.userVwapList) {
                if (this.selectedVwapPair.equalsIgnoreCase(d.getNumerador())) {
                    applyVwapDtoToForm(d);
                    break;
                }
            }
        }
        analyzeVwapPair();
    }

    public void onVwapOperarToggle() {
        if (isReadOnly() || this.selectedAccountId == null) return;
        try {
            java.util.Map<String, Object> payload = new java.util.HashMap<>();
            if (this.currentVwapId != null) payload.put("id", this.currentVwapId);
            payload.put("idCuenta", this.selectedAccountId);
            payload.put("symbol", this.selectedVwapPair);
            payload.put("operar", this.vwapOperar);
            org.springframework.http.HttpHeaders h = new org.springframework.http.HttpHeaders();
            h.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);
            SHARED_REST_TEMPLATE.postForEntity(backendUrl + "/api/v1/user-vwap/update-operar", new org.springframework.http.HttpEntity<>(payload, h), String.class);
            loadUserVwapList();
        } catch (Exception e) {
            log.warn("Error toggle VWAP operar: {}", e.getMessage());
        }
    }

    public void onVwapOperarToggle(UserRatioDto dto) {
        if (isReadOnly() || dto == null) return;
        try {
            java.util.Map<String, Object> payload = new java.util.HashMap<>();
            payload.put("id", dto.getId());
            payload.put("operar", Boolean.TRUE.equals(dto.getOperar()));
            org.springframework.http.HttpHeaders h = new org.springframework.http.HttpHeaders();
            h.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);
            SHARED_REST_TEMPLATE.postForEntity(backendUrl + "/api/v1/user-vwap/update-operar", new org.springframework.http.HttpEntity<>(payload, h), String.class);
            if (this.currentVwapId != null && this.currentVwapId.equals(dto.getId())) {
                this.vwapOperar = Boolean.TRUE.equals(dto.getOperar());
            }
            loadUserVwapList();
        } catch (Exception e) {
            log.warn("Error toggle fila VWAP operar: {}", e.getMessage());
        }
    }

    public void saveUserVwap() {
        if (isReadOnly() || this.selectedAccountId == null) return;
        try {
            java.util.Map<String, Object> payload = new java.util.HashMap<>();
            payload.put("idUsuario", getEffectiveUserId());
            payload.put("idCuenta", this.selectedAccountId);
            payload.put("symbol", this.selectedVwapPair);
            payload.put("temporalidad", this.vwapTimeframe);
            payload.put("periodo", this.vwapDaysBack);
            payload.put("emaFast", this.vwapEmaFast);
            payload.put("emaSlow", this.vwapEmaSlow);
            payload.put("adxPeriod", this.vwapAdxPeriod);
            payload.put("minAdx", this.vwapMinAdx);
            payload.put("minRr", this.vwapMinRr);
            payload.put("maxCrossAge", this.vwapMaxCrossAge);
            payload.put("operar", this.vwapOperar);
            payload.put("usarBreakEven", this.vwapUsarBreakEven);
            payload.put("usarTSL", this.vwapUsarTSL);
            payload.put("accionCierre", this.vwapAccionCierre);
            payload.put("tipoCierre", this.vwapTipoCierre);
            org.springframework.http.HttpHeaders h = new org.springframework.http.HttpHeaders();
            h.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);
            org.springframework.http.ResponseEntity<String> resp = SHARED_REST_TEMPLATE.postForEntity(
                backendUrl + "/api/v1/user-vwap/guardar", new org.springframework.http.HttpEntity<>(payload, h), String.class
            );
            JsonNode n = SHARED_MAPPER.readTree(resp.getBody());
            if (n.has("id")) this.currentVwapId = n.path("id").asInt();
            this.vwapExistsInDb = true;
            loadUserVwapList();
            analyzeVwapPair();
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_INFO,
                    "VWAP Guardado", this.selectedVwapPair + " (" + this.vwapTimeframe + ") actualizado y recalculado."));
        } catch (Exception e) {
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_ERROR, "Error VWAP", e.getMessage()));
        }
    }

    public void deleteUserVwap(UserRatioDto dto) {
        if (isReadOnly() || dto == null) return;
        try {
            java.util.Map<String, Object> payload = new java.util.HashMap<>();
            payload.put("id", dto.getId());
            org.springframework.http.HttpHeaders h = new org.springframework.http.HttpHeaders();
            h.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);
            SHARED_REST_TEMPLATE.postForEntity(backendUrl + "/api/v1/user-vwap/borrar", new org.springframework.http.HttpEntity<>(payload, h), String.class);
            loadUserVwapList();
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_INFO, "Eliminado", dto.getNumerador() + " quitado de VWAP."));
        } catch (Exception e) {
            log.warn("Error borrando VWAP: {}", e.getMessage());
        }
    }

    public void analyzeVwapPair() {
        try {
            if (this.selectedVwapPair == null || this.selectedVwapPair.trim().isEmpty()) return;
            String encSym = java.net.URLEncoder.encode(this.selectedVwapPair, "UTF-8").replace("%2F", "/");
            StringBuilder url = new StringBuilder(backendUrl)
                .append("/api/v1/vwap/analysis/").append(encSym)
                .append("?timeframe=").append(this.vwapTimeframe != null ? this.vwapTimeframe : "15min")
                .append("&days=").append(this.vwapDaysBack > 0 ? this.vwapDaysBack : 60)
                .append("&emaFast=").append(this.vwapEmaFast)
                .append("&emaSlow=").append(this.vwapEmaSlow)
                .append("&adxPeriod=").append(this.vwapAdxPeriod)
                .append("&minAdx=").append(this.vwapMinAdx)
                .append("&minRr=").append(this.vwapMinRr)
                .append("&maxCrossAge=").append(this.vwapMaxCrossAge)
                .append("&usarBreakEven=").append(this.vwapUsarBreakEven)
                .append("&usarTSL=").append(this.vwapUsarTSL);
            if (this.selectedAccountId != null) url.append("&idCuenta=").append(this.selectedAccountId);

            String resp = SHARED_REST_TEMPLATE.getForObject(url.toString(), String.class);
            if (resp == null || resp.isEmpty()) return;
            JsonNode root = SHARED_MAPPER.readTree(resp);
            if (!"success".equalsIgnoreCase(root.path("status").asText())) return;

            this.vwapHistoryJson = root.has("history") ? root.get("history").toString() : "[]";
            this.vwapStateJson = root.has("currentState") ? root.get("currentState").toString() : "{}";
            this.vwapSignalsJson = root.has("signals") ? root.get("signals").toString() : "[]";
            this.vwapActiveTradesJson = root.has("activeTrades") ? root.get("activeTrades").toString() : "[]";
            this.vwapRealTradesJson = root.has("realTrades") ? root.get("realTrades").toString() : "[]";

            SignalBacktestMetricsDto m = new SignalBacktestMetricsDto();
            JsonNode bm = root.path("backtestMetrics");
            m.setTotalTrades(bm.path("totalTrades").asInt(0));
            m.setWinningTrades(bm.path("winningTrades").asInt(0));
            m.setLosingTrades(bm.path("losingTrades").asInt(0));
            m.setWinRate(bm.path("winRate").asDouble(0.0));
            m.setNetProfit(bm.path("netProfit").asDouble(0.0));
            m.setProfitFactor(bm.path("profitFactor").asDouble(0.0));
            m.setMaxDrawdown(bm.path("maxDrawdownPct").asDouble(0.0));
            m.setTotalReturnPct(bm.path("totalReturnPct").asDouble(0.0));
            applyStandardBtCapitalMetrics(m, bm, null);
            this.vwapBtMetrics = m;

            List<SignalTradeDto> btList = new ArrayList<>();
            if (root.has("backtestTrades") && root.get("backtestTrades").isArray()) {
                for (JsonNode tn : root.get("backtestTrades")) {
                    SignalTradeDto td = new SignalTradeDto();
                    td.setDirection(tn.path("direction").asText(""));
                    td.setEntryDate(tn.path("entryDate").asText(""));
                    td.setExitDate(tn.path("exitDate").asText(""));
                    td.setEntryPriceA(tn.path("entryPriceA").asDouble(0.0));
                    td.setExitPriceA(tn.path("exitPriceA").asDouble(0.0));
                    td.setPipsA(tn.path("pipsA").asDouble(0.0));
                    double vPnl = tn.path("pnlUsd").asDouble(tn.path("pnl").asDouble(0.0));
                    td.setPnl(vPnl);
                    td.setIsWin(vPnl >= 0.0);
                    td.setExitReason(tn.path("exitReason").asText(""));
                    applyStandardBtTradeFields(td, tn);
                    btList.add(td);
                }
            }
            this.vwapBtTradesList = btList;
        } catch (Exception e) {
            log.warn("Error analizando VWAP ({}): {}", this.selectedVwapPair, e.getMessage());
        }
    }

    public void calibrarAutoVwap() {
        calibrarAutoStrategy("VWAP");
    }

    public void closeVwapManual(String sym) {
        if (isReadOnly() || this.selectedAccountId == null) return;
        try {
            java.util.Map<String, Object> payload = new java.util.HashMap<>();
            payload.put("symbol", sym != null ? sym : this.selectedVwapPair);
            org.springframework.http.HttpHeaders h = new org.springframework.http.HttpHeaders();
            h.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);
            OPTIMIZER_REST_TEMPLATE.postForEntity(
                backendUrl + "/api/v1/trades/close-vwap/" + this.selectedAccountId,
                new org.springframework.http.HttpEntity<>(payload, h), String.class
            );
            loadUserVwapList();
            loadVwapActiveCycles();
            analyzeVwapPair();
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_INFO, "Cierre VWAP", "Posición cerrada correctamente."));
        } catch (Exception e) {
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_ERROR, "Error Cierre VWAP", e.getMessage()));
        }
    }

    private int activeVwapTabIndex = 0;
    private String activeVwapAccordionIndex = "0";

    public int getActiveVwapTabIndex() { return activeVwapTabIndex; }
    public void setActiveVwapTabIndex(int activeVwapTabIndex) { this.activeVwapTabIndex = activeVwapTabIndex; }
    public String getActiveVwapAccordionIndex() { return activeVwapAccordionIndex; }
    public void setActiveVwapAccordionIndex(String activeVwapAccordionIndex) { this.activeVwapAccordionIndex = activeVwapAccordionIndex; }

    public String getVwapCalibrationTabTitle() {
        return (this.currentVwapId != null && this.currentVwapId > 0)
                ? ("2. Calibración " + this.currentVwapId + " (" + (this.selectedVwapPair != null ? this.selectedVwapPair : "") + ")")
                : ("2. Calibración (" + (this.selectedVwapPair != null ? this.selectedVwapPair : "") + ")");
    }

    public void onVwapAccordionTabChange(org.primefaces.event.TabChangeEvent<?> event) {
        loadVwapActiveCycles();
    }

    public void onSelectUserVwap(UserRatioDto dto) {
        if (dto == null) return;
        applyVwapDtoToForm(dto);
        this.activeVwapAccordionIndex = "1";
        analyzeVwapPair();
        loadVwapActiveCycles();
    }

    public void borrarCurrentVwap() {
        if (this.selectedUserVwap != null) {
            deleteUserVwap(this.selectedUserVwap);
            this.selectedUserVwap = null;
            this.currentVwapId = null;
            this.vwapExistsInDb = false;
        }
    }

    public void cerrarPosicionVwapPorParam() {
        javax.faces.context.FacesContext fc = javax.faces.context.FacesContext.getCurrentInstance();
        String sym = fc != null ? fc.getExternalContext().getRequestParameterMap().get("closeSymbol") : null;
        closeVwapManual((sym != null && !sym.trim().isEmpty()) ? sym.trim() : this.selectedVwapPair);
    }


    // =========================================================================
    // REUSABLE PARSER + ESTRATEGIAS 9 (PATRON4H) Y 10 (SPEEDBOT)
    // =========================================================================
    private void applyStandardBtTradeFields(SignalTradeDto st, JsonNode tn) {
        if (st == null || tn == null) return;
        st.setUnitsA((int) Math.round(tn.path("units").asDouble(tn.path("unitsA").asDouble(0.0))));
        st.setAllocatedCapital(tn.path("allocatedCapital").asDouble(0.0));
        st.setAvailableCapital(tn.path("availableCapital").asDouble(0.0));
        st.setReturnPct(tn.path("returnPct").asDouble(0.0));
        st.setAccumCapital(tn.path("accumCapital").asDouble(0.0));
    }

    private void applyStandardBtCapitalMetrics(SignalBacktestMetricsDto m, JsonNode mNode, Double fallbackCap) {
        if (m == null || mNode == null) return;
        double cap = mNode.path("initialCapital").asDouble(fallbackCap != null && fallbackCap > 0 ? fallbackCap : 1000.0);
        if (cap <= 0) cap = 1000.0;
        double net = mNode.path("netProfit").asDouble(m.getNetProfit() != null ? m.getNetProfit() : 0.0);
        double fin = mNode.has("finalCapital") ? mNode.path("finalCapital").asDouble(cap + net)
                : mNode.path("finalBalance").asDouble(cap + net);
        double retPct = mNode.has("totalReturnPct") ? mNode.path("totalReturnPct").asDouble(cap > 0 ? (net / cap * 100.0) : 0.0)
                : (cap > 0 ? (net / cap * 100.0) : 0.0);
        double capDism = mNode.path("capitalDisminuido").asDouble(0.0);
        double minCap = mNode.has("minCapital") ? mNode.path("minCapital").asDouble(Math.max(0.0, cap - capDism))
                : Math.max(0.0, cap - capDism);
        int opDays = mNode.path("operatedDays").asInt(0);
        m.setInitialCapital(cap);
        m.setFinalCapital(fin);
        m.setTotalReturnPct(retPct);
        m.setCapitalDisminuido(capDism);
        m.setMinCapital(minCap);
        m.setOperatedDays(opDays);
    }

    private void sortSec1ByPlaDescThenAlpha(List<UserRatioDto> list) {
        if (list == null || list.size() <= 1) return;
        list.sort((a, b) -> {
            int prA = a != null ? a.getPriorityRank() : 999999;
            int prB = b != null ? b.getPriorityRank() : 999999;
            int cmp = Integer.compare(prA, prB);
            if (cmp != 0) return cmp;
            double plaA = (a != null && a.isHasWeeklyActivity()) ? a.getPnlPct() : 0.0;
            double plaB = (b != null && b.isHasWeeklyActivity()) ? b.getPnlPct() : 0.0;
            cmp = Double.compare(plaB, plaA);
            if (cmp != 0) return cmp;
            String nA = (a != null && a.getNumerador() != null) ? a.getNumerador().trim().toLowerCase(java.util.Locale.ROOT) : "";
            String nB = (b != null && b.getNumerador() != null) ? b.getNumerador().trim().toLowerCase(java.util.Locale.ROOT) : "";
            cmp = nA.compareTo(nB);
            if (cmp != 0) return cmp;
            String dA = (a != null && a.getDenominador() != null) ? a.getDenominador().trim().toLowerCase(java.util.Locale.ROOT) : "";
            String dB = (b != null && b.getDenominador() != null) ? b.getDenominador().trim().toLowerCase(java.util.Locale.ROOT) : "";
            return dA.compareTo(dB);
        });
    }

    private List<UserRatioDto> parseGenericSingleStrategyList(String resp) {
        List<UserRatioDto> list = new ArrayList<>();
        try {
            if (resp != null && !resp.isEmpty()) {
                JsonNode arr = SHARED_MAPPER.readTree(resp);
                if (arr.isArray()) {
                    for (JsonNode n : arr) {
                        UserRatioDto dto = new UserRatioDto();
                        dto.setId(n.path("id").asInt());
                        dto.setNumerador(n.path("symbol").asText(""));
                        dto.setTemporalidad(n.path("temporalidad").asText("15min"));
                        dto.setPeriodo(n.path("periodo").asInt(60));
                        dto.setMinRr(n.path("minRr").asDouble(1.5));
                        dto.setOperar(n.path("operar").asBoolean(false));
                        dto.setUsarBreakEven(n.path("usarBreakEven").asBoolean(true));
                        dto.setUsarTSL(n.path("usarTSL").asBoolean(false));
                        dto.setOrigen(n.path("origen").asText("MANUAL"));
                        dto.setEstadoRecomendacion(n.path("estadoRecomendacion").asText("MANUAL"));
                        dto.setOpenTrades(n.path("openTrades").asInt(0));
                        dto.setClosedTrades(n.path("closedTrades").asInt(0));
                        dto.setWinningTrades(n.path("winningTrades").asInt(0));
                        dto.setWinRate(n.path("winRate").asDouble(0.0));
                        dto.setNetProfit(n.path("netProfit").asDouble(0.0));
                        dto.setTotalWeekMargin(n.path("totalWeekMargin").asDouble(0.0));
                        dto.setPnlPct(n.path("pnlPct").asDouble(0.0));
                        dto.setCompatible(n.path("compatible").asBoolean(true));
                        dto.setInsufficientCapital(n.path("insufficientCapital").asBoolean(false));
                        dto.setInsufficientCapitalReason(n.path("insufficientCapitalReason").asText(""));
                        dto.setLossUsdAlert(n.path("lossUsdAlert").asBoolean(false));
                        dto.setLossUsdLimit(n.path("lossUsdLimit").asDouble(0.0));
                        dto.setPorcentajePerdida(n.path("porcentajePerdida").asDouble(1.5));
                        dto.setPriorityRank(n.path("priorityRank").asInt(999999));
                        dto.setFvgMinPct(n.path("fvgMinPct").asDouble(0.0001));
                        dto.setDisplacementPct(n.path("displacementPct").asDouble(0.0005));
                        dto.setAtrMult(n.path("atrMult").asDouble(1.5));
                        dto.setBodyRatio(n.path("bodyRatio").asDouble(0.75));
                        dto.setConfirmRatio(n.path("confirmRatio").asDouble(0.30));
                        list.add(dto);
                    }
                }
            }
        } catch (Exception e) {
            log.warn("Error parseando lista estrategia: {}", e.getMessage());
        }
        return list;
    }

    // --- PATRON4H ---
    private List<UserRatioDto> userPatron4hList = new ArrayList<>();
    private UserRatioDto selectedUserPatron4h;
    private Integer currentPatron4hId;
    private boolean patron4hExistsInDb = false;
    private String selectedPatron4hPair = "USD/CAD";
    private String patron4hTimeframe = "4h";
    private int patron4hDaysBack = 60;
    private double patron4hFvgMinPct = 0.0001;
    private double patron4hDisplacementPct = 0.0005;
    private double patron4hAtrMult = 1.5;
    private double patron4hMinRr = 1.5;
    private boolean patron4hOperar = false;
    private boolean patron4hUsarBreakEven = true;
    private boolean patron4hUsarTSL = false;
    private int activePatron4hTabIndex = 0;
    private String activePatron4hAccordionIndex = "0";
    private String patron4hHistoryJson = "[]";
    private String patron4hStateJson = "{}";
    private String patron4hSignalsJson = "[]";
    private String patron4hActiveTradesJson = "[]";
    private String patron4hRealTradesJson = "[]";
    private List<SignalTradeDto> patron4hBtTradesList = new ArrayList<>();
    private SignalBacktestMetricsDto patron4hBtMetrics = new SignalBacktestMetricsDto();

    public List<UserRatioDto> getUserPatron4hList() { return userPatron4hList; }
    public UserRatioDto getSelectedUserPatron4h() { return selectedUserPatron4h; }
    public void setSelectedUserPatron4h(UserRatioDto v) { this.selectedUserPatron4h = v; }
    public Integer getCurrentPatron4hId() { return currentPatron4hId; }
    public boolean isPatron4hExistsInDb() { return patron4hExistsInDb; }
    public String getSelectedPatron4hPair() { return selectedPatron4hPair; }
    public void setSelectedPatron4hPair(String v) { this.selectedPatron4hPair = v; }
    public String getPatron4hTimeframe() { return patron4hTimeframe; }
    public void setPatron4hTimeframe(String v) { this.patron4hTimeframe = v; }
    public int getPatron4hDaysBack() { return patron4hDaysBack; }
    public void setPatron4hDaysBack(int v) { this.patron4hDaysBack = v; }
    public double getPatron4hFvgMinPct() { return patron4hFvgMinPct; }
    public void setPatron4hFvgMinPct(double v) { this.patron4hFvgMinPct = v; }
    public double getPatron4hDisplacementPct() { return patron4hDisplacementPct; }
    public void setPatron4hDisplacementPct(double v) { this.patron4hDisplacementPct = v; }
    public double getPatron4hAtrMult() { return patron4hAtrMult; }
    public void setPatron4hAtrMult(double v) { this.patron4hAtrMult = v; }
    public double getPatron4hMinRr() { return patron4hMinRr; }
    public void setPatron4hMinRr(double v) { this.patron4hMinRr = v; }
    public boolean isPatron4hOperar() { return patron4hOperar; }
    public void setPatron4hOperar(boolean v) { this.patron4hOperar = v; }
    public boolean isPatron4hUsarBreakEven() { return patron4hUsarBreakEven; }
    public void setPatron4hUsarBreakEven(boolean v) { this.patron4hUsarBreakEven = v; }
    public boolean isPatron4hUsarTSL() { return patron4hUsarTSL; }
    public void setPatron4hUsarTSL(boolean v) { this.patron4hUsarTSL = v; }
    public int getActivePatron4hTabIndex() { return activePatron4hTabIndex; }
    public void setActivePatron4hTabIndex(int v) { this.activePatron4hTabIndex = v; }
    public String getActivePatron4hAccordionIndex() { return activePatron4hAccordionIndex; }
    public void setActivePatron4hAccordionIndex(String v) { this.activePatron4hAccordionIndex = v; }
    public String getPatron4hHistoryJson() { return patron4hHistoryJson; }
    public String getPatron4hStateJson() { return patron4hStateJson; }
    public String getPatron4hSignalsJson() { return patron4hSignalsJson; }
    public String getPatron4hActiveTradesJson() { return patron4hActiveTradesJson; }
    public String getPatron4hRealTradesJson() { return patron4hRealTradesJson; }
    public List<SignalTradeDto> getPatron4hBtTradesList() { return patron4hBtTradesList; }
    public SignalBacktestMetricsDto getPatron4hBtMetrics() { return patron4hBtMetrics; }
    public boolean isPatron4hHasActivePosition() { return hasOpenTradeInList(this.userPatron4hList, this.selectedPatron4hPair); }
    public String getPatron4hCalibrationTabTitle() {
        return (this.currentPatron4hId != null && this.currentPatron4hId > 0)
            ? ("2. Calibración " + this.currentPatron4hId + " (" + (this.selectedPatron4hPair != null ? this.selectedPatron4hPair : "") + ")")
            : ("2. Calibración (" + (this.selectedPatron4hPair != null ? this.selectedPatron4hPair : "") + ")");
    }
    public void onPatron4hAccordionTabChange(org.primefaces.event.TabChangeEvent<?> event) { loadPatron4hActiveCycles(); }

    public void initPatron4hState() {
        if (this.selectedAccountId == null || this.userAccountsCombo == null || this.userAccountsCombo.isEmpty()) {
            loadUserAccounts();
        }
        this.activePatron4hAccordionIndex = "0";
        loadUserPatron4hList();
        if (this.userPatron4hList != null && !this.userPatron4hList.isEmpty()) {
            UserRatioDto target = this.userPatron4hList.get(0);
            for (UserRatioDto d : this.userPatron4hList) {
                if (this.selectedPatron4hPair != null && this.selectedPatron4hPair.equalsIgnoreCase(d.getNumerador())) { target = d; break; }
            }
            applyPatron4hDtoToForm(target);
        }
        loadPatron4hActiveCycles();
        analyzePatron4hPair();
    }

    private void applyPatron4hDtoToForm(UserRatioDto dto) {
        if (dto == null) return;
        this.selectedUserPatron4h = dto;
        this.currentPatron4hId = dto.getId();
        this.patron4hExistsInDb = true;
        this.selectedPatron4hPair = dto.getNumerador();
        this.patron4hTimeframe = dto.getTemporalidad() != null ? dto.getTemporalidad() : "4h";
        this.patron4hDaysBack = dto.getPeriodo() != null && dto.getPeriodo() > 0 ? dto.getPeriodo() : 60;
        this.patron4hFvgMinPct = dto.getFvgMinPct();
        this.patron4hDisplacementPct = dto.getDisplacementPct();
        this.patron4hAtrMult = dto.getAtrMult() != null ? dto.getAtrMult() : 1.5;
        this.patron4hMinRr = dto.getMinRr() != null ? dto.getMinRr() : 1.5;
        this.patron4hOperar = Boolean.TRUE.equals(dto.getOperar());
        this.patron4hUsarBreakEven = Boolean.TRUE.equals(dto.getUsarBreakEven());
        this.patron4hUsarTSL = Boolean.TRUE.equals(dto.getUsarTSL());
    }

    public void loadUserPatron4hList() {
        try {
            Integer uid = getEffectiveUserId();
            if (uid == null || this.selectedAccountId == null) return;
            String resp = SHARED_REST_TEMPLATE.getForObject(backendUrl + "/api/v1/user-patron4h/" + uid + "?idCuenta=" + this.selectedAccountId, String.class);
            List<UserRatioDto> p4l = parseGenericSingleStrategyList(resp);
            sortSec1ByPlaDescThenAlpha(p4l);
            this.userPatron4hList = p4l;
        } catch (Exception e) { log.warn("Error cargando userPATRON4H: {}", e.getMessage()); }
    }

    public void loadPatron4hActiveCycles() {
        try {
            if (this.selectedAccountId == null) return;
            String resp = SHARED_REST_TEMPLATE.getForObject(backendUrl + "/api/v1/trades/active-summary-patron4h/" + this.selectedAccountId, String.class);
            this.patron4hActiveTradesJson = (resp != null && !resp.isEmpty()) ? resp : "[]";
        } catch (Exception e) { this.patron4hActiveTradesJson = "[]"; }
    }

    public void pollPatron4hLive() {
        if (!"PATRON4H".equals(this.activeStrategy)) return;
        loadPatron4hActiveCycles();
    }

    public void onPatron4hRowSelect(org.primefaces.event.SelectEvent<UserRatioDto> event) {
        if (event != null && event.getObject() != null) { applyPatron4hDtoToForm(event.getObject()); analyzePatron4hPair(); }
    }

    public void onSelectUserPatron4h(UserRatioDto dto) {
        if (dto == null) return;
        applyPatron4hDtoToForm(dto);
        this.activePatron4hAccordionIndex = "1";
        analyzePatron4hPair();
        loadPatron4hActiveCycles();
    }

    public void onPatron4hSymbolChange() {
        this.patron4hExistsInDb = false; this.currentPatron4hId = null;
        if (this.userPatron4hList != null && this.selectedPatron4hPair != null) {
            for (UserRatioDto d : this.userPatron4hList) {
                if (this.selectedPatron4hPair.equalsIgnoreCase(d.getNumerador())) { applyPatron4hDtoToForm(d); break; }
            }
        }
        analyzePatron4hPair();
    }

    public void onPatron4hOperarToggle() {
        if (isReadOnly() || this.selectedAccountId == null) return;
        try {
            java.util.Map<String, Object> p = new java.util.HashMap<>();
            if (this.currentPatron4hId != null) p.put("id", this.currentPatron4hId);
            p.put("idCuenta", this.selectedAccountId); p.put("symbol", this.selectedPatron4hPair); p.put("operar", this.patron4hOperar);
            org.springframework.http.HttpHeaders h = new org.springframework.http.HttpHeaders();
            h.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);
            SHARED_REST_TEMPLATE.postForEntity(backendUrl + "/api/v1/user-patron4h/update-operar", new org.springframework.http.HttpEntity<>(p, h), String.class);
            loadUserPatron4hList();
        } catch (Exception e) { log.warn("Error toggle PATRON4H: {}", e.getMessage()); }
    }

    public void onPatron4hOperarToggle(UserRatioDto dto) {
        if (isReadOnly() || dto == null) return;
        try {
            java.util.Map<String, Object> p = new java.util.HashMap<>();
            p.put("id", dto.getId()); p.put("operar", Boolean.TRUE.equals(dto.getOperar()));
            org.springframework.http.HttpHeaders h = new org.springframework.http.HttpHeaders();
            h.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);
            SHARED_REST_TEMPLATE.postForEntity(backendUrl + "/api/v1/user-patron4h/update-operar", new org.springframework.http.HttpEntity<>(p, h), String.class);
            if (this.currentPatron4hId != null && this.currentPatron4hId.equals(dto.getId())) this.patron4hOperar = Boolean.TRUE.equals(dto.getOperar());
            loadUserPatron4hList();
        } catch (Exception e) { log.warn("Error toggle fila PATRON4H: {}", e.getMessage()); }
    }

    public void saveUserPatron4h() {
        if (isReadOnly() || this.selectedAccountId == null) return;
        try {
            java.util.Map<String, Object> p = new java.util.HashMap<>();
            p.put("idUsuario", getEffectiveUserId()); p.put("idCuenta", this.selectedAccountId);
            p.put("symbol", this.selectedPatron4hPair); p.put("temporalidad", this.patron4hTimeframe);
            p.put("periodo", this.patron4hDaysBack); p.put("fvgMinPct", this.patron4hFvgMinPct);
            p.put("displacementPct", this.patron4hDisplacementPct); p.put("atrMult", this.patron4hAtrMult);
            p.put("minRr", this.patron4hMinRr); p.put("operar", this.patron4hOperar);
            p.put("usarBreakEven", this.patron4hUsarBreakEven); p.put("usarTSL", this.patron4hUsarTSL);
            org.springframework.http.HttpHeaders h = new org.springframework.http.HttpHeaders();
            h.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);
            org.springframework.http.ResponseEntity<String> r = SHARED_REST_TEMPLATE.postForEntity(backendUrl + "/api/v1/user-patron4h/guardar", new org.springframework.http.HttpEntity<>(p, h), String.class);
            JsonNode n = SHARED_MAPPER.readTree(r.getBody());
            if (n.has("id")) this.currentPatron4hId = n.path("id").asInt();
            this.patron4hExistsInDb = true;
            loadUserPatron4hList(); analyzePatron4hPair();
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_INFO, "PATRON4H Guardado", this.selectedPatron4hPair + " actualizado."));
        } catch (Exception e) {
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_ERROR, "Error PATRON4H", e.getMessage()));
        }
    }

    public void deleteUserPatron4h(UserRatioDto dto) {
        if (isReadOnly() || dto == null) return;
        try {
            java.util.Map<String, Object> p = new java.util.HashMap<>(); p.put("id", dto.getId());
            org.springframework.http.HttpHeaders h = new org.springframework.http.HttpHeaders(); h.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);
            SHARED_REST_TEMPLATE.postForEntity(backendUrl + "/api/v1/user-patron4h/borrar", new org.springframework.http.HttpEntity<>(p, h), String.class);
            loadUserPatron4hList();
        } catch (Exception e) { log.warn("Error borrando PATRON4H: {}", e.getMessage()); }
    }

    public void borrarCurrentPatron4h() {
        if (this.selectedUserPatron4h != null) { deleteUserPatron4h(this.selectedUserPatron4h); this.selectedUserPatron4h = null; this.currentPatron4hId = null; this.patron4hExistsInDb = false; }
    }

    public void analyzePatron4hPair() {
        try {
            if (this.selectedPatron4hPair == null || this.selectedPatron4hPair.trim().isEmpty()) return;
            String encSym = java.net.URLEncoder.encode(this.selectedPatron4hPair, "UTF-8").replace("%2F", "/");
            String url = backendUrl + "/api/v1/patron4h/analysis/" + encSym
                + "?timeframe=" + this.patron4hTimeframe + "&days=" + this.patron4hDaysBack
                + "&fvgMinPct=" + this.patron4hFvgMinPct + "&displacementPct=" + this.patron4hDisplacementPct
                + "&atrMult=" + this.patron4hAtrMult + "&minRr=" + this.patron4hMinRr
                + "&usarBreakEven=" + this.patron4hUsarBreakEven + "&usarTSL=" + this.patron4hUsarTSL
                + (this.selectedAccountId != null ? ("&idCuenta=" + this.selectedAccountId) : "");
            String resp = SHARED_REST_TEMPLATE.getForObject(url, String.class);
            if (resp == null || resp.isEmpty()) return;
            JsonNode root = SHARED_MAPPER.readTree(resp);
            if (!"success".equalsIgnoreCase(root.path("status").asText())) return;
            this.patron4hHistoryJson = root.has("history") ? root.get("history").toString() : "[]";
            this.patron4hStateJson = root.has("currentState") ? root.get("currentState").toString() : "{}";
            this.patron4hSignalsJson = root.has("signals") ? root.get("signals").toString() : "[]";
            this.patron4hActiveTradesJson = root.has("activeTrades") ? root.get("activeTrades").toString() : "[]";
            this.patron4hRealTradesJson = root.has("realTrades") ? root.get("realTrades").toString() : "[]";
            JsonNode bm = root.path("backtestMetrics");
            SignalBacktestMetricsDto m = new SignalBacktestMetricsDto();
            m.setTotalTrades(bm.path("totalTrades").asInt(0)); m.setWinningTrades(bm.path("winningTrades").asInt(0));
            m.setLosingTrades(bm.path("losingTrades").asInt(0)); m.setWinRate(bm.path("winRate").asDouble(0.0));
            m.setNetProfit(bm.path("netProfit").asDouble(0.0)); m.setProfitFactor(bm.path("profitFactor").asDouble(0.0));
            m.setMaxDrawdown(bm.path("maxDrawdownPct").asDouble(0.0)); m.setTotalReturnPct(bm.path("totalReturnPct").asDouble(0.0));
            applyStandardBtCapitalMetrics(m, bm, null);
            this.patron4hBtMetrics = m;
            List<SignalTradeDto> btList = new ArrayList<>();
            if (root.has("backtestTrades") && root.get("backtestTrades").isArray()) {
                for (JsonNode tn : root.get("backtestTrades")) {
                    SignalTradeDto td = new SignalTradeDto();
                    td.setDirection(tn.path("direction").asText("")); td.setEntryDate(tn.path("entryDate").asText(""));
                    td.setExitDate(tn.path("exitDate").asText("")); td.setEntryPriceA(tn.path("entryPriceA").asDouble(0.0));
                    td.setExitPriceA(tn.path("exitPriceA").asDouble(0.0)); td.setPipsA(tn.path("pipsA").asDouble(0.0));
                    double vp = tn.path("pnlUsd").asDouble(tn.path("pnl").asDouble(0.0)); td.setPnl(vp); td.setIsWin(vp >= 0.0);
                    td.setExitReason(tn.path("exitReason").asText("")); applyStandardBtTradeFields(td, tn); btList.add(td);
                }
            }
            this.patron4hBtTradesList = btList;
        } catch (Exception e) { log.warn("Error analizando PATRON4H: {}", e.getMessage()); }
    }

    public void calibrarAutoPatron4h() { calibrarAutoStrategy("PATRON4H"); }

    public void closePatron4hManual(String sym) {
        if (isReadOnly() || this.selectedAccountId == null) return;
        try {
            java.util.Map<String, Object> p = new java.util.HashMap<>();
            p.put("symbol", sym != null ? sym : this.selectedPatron4hPair);
            org.springframework.http.HttpHeaders h = new org.springframework.http.HttpHeaders(); h.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);
            OPTIMIZER_REST_TEMPLATE.postForEntity(backendUrl + "/api/v1/trades/close-patron4h/" + this.selectedAccountId, new org.springframework.http.HttpEntity<>(p, h), String.class);
            loadUserPatron4hList(); loadPatron4hActiveCycles(); analyzePatron4hPair();
        } catch (Exception e) { log.warn("Error cierre PATRON4H: {}", e.getMessage()); }
    }

    public void cerrarPosicionPatron4hPorParam() {
        javax.faces.context.FacesContext fc = javax.faces.context.FacesContext.getCurrentInstance();
        String sym = fc != null ? fc.getExternalContext().getRequestParameterMap().get("closeSymbol") : null;
        closePatron4hManual((sym != null && !sym.trim().isEmpty()) ? sym.trim() : this.selectedPatron4hPair);
    }

    // --- SPEEDBOT ---
    private List<UserRatioDto> userSpeedBotList = new ArrayList<>();
    private UserRatioDto selectedUserSpeedBot;
    private Integer currentSpeedBotId;
    private boolean speedBotExistsInDb = false;
    private String selectedSpeedBotPair = "NAS100";
    private String speedBotTimeframe = "15min";
    private int speedBotDaysBack = 60;
    private double speedBotAtrMult = 1.2;
    private double speedBotBodyRatio = 0.75;
    private double speedBotConfirmRatio = 0.30;
    private double speedBotMinRr = 2.0;
    private boolean speedBotOperar = false;
    private boolean speedBotUsarBreakEven = true;
    private boolean speedBotUsarTSL = false;
    private int activeSpeedBotTabIndex = 0;
    private String activeSpeedBotAccordionIndex = "0";
    private String speedBotHistoryJson = "[]";
    private String speedBotStateJson = "{}";
    private String speedBotSignalsJson = "[]";
    private String speedBotActiveTradesJson = "[]";
    private String speedBotRealTradesJson = "[]";
    private List<SignalTradeDto> speedBotBtTradesList = new ArrayList<>();
    private SignalBacktestMetricsDto speedBotBtMetrics = new SignalBacktestMetricsDto();

    public List<UserRatioDto> getUserSpeedBotList() { return userSpeedBotList; }
    public UserRatioDto getSelectedUserSpeedBot() { return selectedUserSpeedBot; }
    public void setSelectedUserSpeedBot(UserRatioDto v) { this.selectedUserSpeedBot = v; }
    public Integer getCurrentSpeedBotId() { return currentSpeedBotId; }
    public boolean isSpeedBotExistsInDb() { return speedBotExistsInDb; }
    public String getSelectedSpeedBotPair() { return selectedSpeedBotPair; }
    public void setSelectedSpeedBotPair(String v) { this.selectedSpeedBotPair = v; }
    public String getSpeedBotTimeframe() { return speedBotTimeframe; }
    public void setSpeedBotTimeframe(String v) { this.speedBotTimeframe = v; }
    public int getSpeedBotDaysBack() { return speedBotDaysBack; }
    public void setSpeedBotDaysBack(int v) { this.speedBotDaysBack = v; }
    public double getSpeedBotAtrMult() { return speedBotAtrMult; }
    public void setSpeedBotAtrMult(double v) { this.speedBotAtrMult = v; }
    public double getSpeedBotBodyRatio() { return speedBotBodyRatio; }
    public void setSpeedBotBodyRatio(double v) { this.speedBotBodyRatio = v; }
    public double getSpeedBotConfirmRatio() { return speedBotConfirmRatio; }
    public void setSpeedBotConfirmRatio(double v) { this.speedBotConfirmRatio = v; }
    public double getSpeedBotMinRr() { return speedBotMinRr; }
    public void setSpeedBotMinRr(double v) { this.speedBotMinRr = v; }
    public boolean isSpeedBotOperar() { return speedBotOperar; }
    public void setSpeedBotOperar(boolean v) { this.speedBotOperar = v; }
    public boolean isSpeedBotUsarBreakEven() { return speedBotUsarBreakEven; }
    public void setSpeedBotUsarBreakEven(boolean v) { this.speedBotUsarBreakEven = v; }
    public boolean isSpeedBotUsarTSL() { return speedBotUsarTSL; }
    public void setSpeedBotUsarTSL(boolean v) { this.speedBotUsarTSL = v; }
    public int getActiveSpeedBotTabIndex() { return activeSpeedBotTabIndex; }
    public void setActiveSpeedBotTabIndex(int v) { this.activeSpeedBotTabIndex = v; }
    public String getActiveSpeedBotAccordionIndex() { return activeSpeedBotAccordionIndex; }
    public void setActiveSpeedBotAccordionIndex(String v) { this.activeSpeedBotAccordionIndex = v; }
    public String getSpeedBotHistoryJson() { return speedBotHistoryJson; }
    public String getSpeedBotStateJson() { return speedBotStateJson; }
    public String getSpeedBotSignalsJson() { return speedBotSignalsJson; }
    public String getSpeedBotActiveTradesJson() { return speedBotActiveTradesJson; }
    public String getSpeedBotRealTradesJson() { return speedBotRealTradesJson; }
    public List<SignalTradeDto> getSpeedBotBtTradesList() { return speedBotBtTradesList; }
    public SignalBacktestMetricsDto getSpeedBotBtMetrics() { return speedBotBtMetrics; }
    public boolean isSpeedBotHasActivePosition() { return hasOpenTradeInList(this.userSpeedBotList, this.selectedSpeedBotPair); }
    public String getSpeedBotCalibrationTabTitle() {
        return (this.currentSpeedBotId != null && this.currentSpeedBotId > 0)
            ? ("2. Calibración " + this.currentSpeedBotId + " (" + (this.selectedSpeedBotPair != null ? this.selectedSpeedBotPair : "") + ")")
            : ("2. Calibración (" + (this.selectedSpeedBotPair != null ? this.selectedSpeedBotPair : "") + ")");
    }
    public void onSpeedBotAccordionTabChange(org.primefaces.event.TabChangeEvent<?> event) { loadSpeedBotActiveCycles(); }

    public void initSpeedBotState() {
        if (this.selectedAccountId == null || this.userAccountsCombo == null || this.userAccountsCombo.isEmpty()) {
            loadUserAccounts();
        }
        this.activeSpeedBotAccordionIndex = "0";
        loadUserSpeedBotList();
        if (this.userSpeedBotList != null && !this.userSpeedBotList.isEmpty()) {
            UserRatioDto target = this.userSpeedBotList.get(0);
            for (UserRatioDto d : this.userSpeedBotList) {
                if (this.selectedSpeedBotPair != null && this.selectedSpeedBotPair.equalsIgnoreCase(d.getNumerador())) { target = d; break; }
            }
            applySpeedBotDtoToForm(target);
        }
        loadSpeedBotActiveCycles();
        analyzeSpeedBotPair();
    }

    private void applySpeedBotDtoToForm(UserRatioDto dto) {
        if (dto == null) return;
        this.selectedUserSpeedBot = dto;
        this.currentSpeedBotId = dto.getId();
        this.speedBotExistsInDb = true;
        this.selectedSpeedBotPair = dto.getNumerador();
        this.speedBotTimeframe = dto.getTemporalidad() != null ? dto.getTemporalidad() : "15min";
        this.speedBotDaysBack = dto.getPeriodo() != null && dto.getPeriodo() > 0 ? dto.getPeriodo() : 60;
        this.speedBotAtrMult = dto.getAtrMult() != null ? dto.getAtrMult() : 1.2;
        this.speedBotBodyRatio = dto.getBodyRatio();
        this.speedBotConfirmRatio = dto.getConfirmRatio();
        this.speedBotMinRr = dto.getMinRr() != null ? dto.getMinRr() : 2.0;
        this.speedBotOperar = Boolean.TRUE.equals(dto.getOperar());
        this.speedBotUsarBreakEven = Boolean.TRUE.equals(dto.getUsarBreakEven());
        this.speedBotUsarTSL = Boolean.TRUE.equals(dto.getUsarTSL());
    }

    public void loadUserSpeedBotList() {
        try {
            Integer uid = getEffectiveUserId();
            if (uid == null || this.selectedAccountId == null) return;
            String resp = SHARED_REST_TEMPLATE.getForObject(backendUrl + "/api/v1/user-speedbot/" + uid + "?idCuenta=" + this.selectedAccountId, String.class);
            List<UserRatioDto> sbl = parseGenericSingleStrategyList(resp);
            sortSec1ByPlaDescThenAlpha(sbl);
            this.userSpeedBotList = sbl;
        } catch (Exception e) { log.warn("Error cargando userSPEEDBOT: {}", e.getMessage()); }
    }

    public void loadSpeedBotActiveCycles() {
        try {
            if (this.selectedAccountId == null) return;
            String resp = SHARED_REST_TEMPLATE.getForObject(backendUrl + "/api/v1/trades/active-summary-speedbot/" + this.selectedAccountId, String.class);
            this.speedBotActiveTradesJson = (resp != null && !resp.isEmpty()) ? resp : "[]";
        } catch (Exception e) { this.speedBotActiveTradesJson = "[]"; }
    }

    public void pollSpeedBotLive() {
        if (!"SPEEDBOT".equals(this.activeStrategy)) return;
        loadSpeedBotActiveCycles();
    }

    public void onSpeedBotRowSelect(org.primefaces.event.SelectEvent<UserRatioDto> event) {
        if (event != null && event.getObject() != null) { applySpeedBotDtoToForm(event.getObject()); analyzeSpeedBotPair(); }
    }

    public void onSelectUserSpeedBot(UserRatioDto dto) {
        if (dto == null) return;
        applySpeedBotDtoToForm(dto);
        this.activeSpeedBotAccordionIndex = "1";
        analyzeSpeedBotPair();
        loadSpeedBotActiveCycles();
    }

    public void onSpeedBotSymbolChange() {
        this.speedBotExistsInDb = false; this.currentSpeedBotId = null;
        if (this.userSpeedBotList != null && this.selectedSpeedBotPair != null) {
            for (UserRatioDto d : this.userSpeedBotList) {
                if (this.selectedSpeedBotPair.equalsIgnoreCase(d.getNumerador())) { applySpeedBotDtoToForm(d); break; }
            }
        }
        analyzeSpeedBotPair();
    }

    public void onSpeedBotOperarToggle() {
        if (isReadOnly() || this.selectedAccountId == null) return;
        try {
            java.util.Map<String, Object> p = new java.util.HashMap<>();
            if (this.currentSpeedBotId != null) p.put("id", this.currentSpeedBotId);
            p.put("idCuenta", this.selectedAccountId); p.put("symbol", this.selectedSpeedBotPair); p.put("operar", this.speedBotOperar);
            org.springframework.http.HttpHeaders h = new org.springframework.http.HttpHeaders();
            h.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);
            SHARED_REST_TEMPLATE.postForEntity(backendUrl + "/api/v1/user-speedbot/update-operar", new org.springframework.http.HttpEntity<>(p, h), String.class);
            loadUserSpeedBotList();
        } catch (Exception e) { log.warn("Error toggle SPEEDBOT: {}", e.getMessage()); }
    }

    public void onSpeedBotOperarToggle(UserRatioDto dto) {
        if (isReadOnly() || dto == null) return;
        try {
            java.util.Map<String, Object> p = new java.util.HashMap<>();
            p.put("id", dto.getId()); p.put("operar", Boolean.TRUE.equals(dto.getOperar()));
            org.springframework.http.HttpHeaders h = new org.springframework.http.HttpHeaders();
            h.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);
            SHARED_REST_TEMPLATE.postForEntity(backendUrl + "/api/v1/user-speedbot/update-operar", new org.springframework.http.HttpEntity<>(p, h), String.class);
            if (this.currentSpeedBotId != null && this.currentSpeedBotId.equals(dto.getId())) this.speedBotOperar = Boolean.TRUE.equals(dto.getOperar());
            loadUserSpeedBotList();
        } catch (Exception e) { log.warn("Error toggle fila SPEEDBOT: {}", e.getMessage()); }
    }

    public void saveUserSpeedBot() {
        if (isReadOnly() || this.selectedAccountId == null) return;
        try {
            java.util.Map<String, Object> p = new java.util.HashMap<>();
            p.put("idUsuario", getEffectiveUserId()); p.put("idCuenta", this.selectedAccountId);
            p.put("symbol", this.selectedSpeedBotPair); p.put("temporalidad", this.speedBotTimeframe);
            p.put("periodo", this.speedBotDaysBack); p.put("atrMult", this.speedBotAtrMult);
            p.put("bodyRatio", this.speedBotBodyRatio); p.put("confirmRatio", this.speedBotConfirmRatio);
            p.put("minRr", this.speedBotMinRr); p.put("operar", this.speedBotOperar);
            p.put("usarBreakEven", this.speedBotUsarBreakEven); p.put("usarTSL", this.speedBotUsarTSL);
            org.springframework.http.HttpHeaders h = new org.springframework.http.HttpHeaders();
            h.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);
            org.springframework.http.ResponseEntity<String> r = SHARED_REST_TEMPLATE.postForEntity(backendUrl + "/api/v1/user-speedbot/guardar", new org.springframework.http.HttpEntity<>(p, h), String.class);
            JsonNode n = SHARED_MAPPER.readTree(r.getBody());
            if (n.has("id")) this.currentSpeedBotId = n.path("id").asInt();
            this.speedBotExistsInDb = true;
            loadUserSpeedBotList(); analyzeSpeedBotPair();
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_INFO, "SPEEDBOT Guardado", this.selectedSpeedBotPair + " actualizado."));
        } catch (Exception e) {
            javax.faces.context.FacesContext.getCurrentInstance().addMessage(null,
                new javax.faces.application.FacesMessage(javax.faces.application.FacesMessage.SEVERITY_ERROR, "Error SPEEDBOT", e.getMessage()));
        }
    }

    public void deleteUserSpeedBot(UserRatioDto dto) {
        if (isReadOnly() || dto == null) return;
        try {
            java.util.Map<String, Object> p = new java.util.HashMap<>(); p.put("id", dto.getId());
            org.springframework.http.HttpHeaders h = new org.springframework.http.HttpHeaders(); h.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);
            SHARED_REST_TEMPLATE.postForEntity(backendUrl + "/api/v1/user-speedbot/borrar", new org.springframework.http.HttpEntity<>(p, h), String.class);
            loadUserSpeedBotList();
        } catch (Exception e) { log.warn("Error borrando SPEEDBOT: {}", e.getMessage()); }
    }

    public void borrarCurrentSpeedBot() {
        if (this.selectedUserSpeedBot != null) { deleteUserSpeedBot(this.selectedUserSpeedBot); this.selectedUserSpeedBot = null; this.currentSpeedBotId = null; this.speedBotExistsInDb = false; }
    }

    public void analyzeSpeedBotPair() {
        try {
            if (this.selectedSpeedBotPair == null || this.selectedSpeedBotPair.trim().isEmpty()) return;
            String encSym = java.net.URLEncoder.encode(this.selectedSpeedBotPair, "UTF-8").replace("%2F", "/");
            String url = backendUrl + "/api/v1/speedbot/analysis/" + encSym
                + "?timeframe=" + this.speedBotTimeframe + "&days=" + this.speedBotDaysBack
                + "&atrMult=" + this.speedBotAtrMult + "&bodyRatio=" + this.speedBotBodyRatio
                + "&confirmRatio=" + this.speedBotConfirmRatio + "&minRr=" + this.speedBotMinRr
                + "&usarBreakEven=" + this.speedBotUsarBreakEven + "&usarTSL=" + this.speedBotUsarTSL
                + (this.selectedAccountId != null ? ("&idCuenta=" + this.selectedAccountId) : "");
            String resp = SHARED_REST_TEMPLATE.getForObject(url, String.class);
            if (resp == null || resp.isEmpty()) return;
            JsonNode root = SHARED_MAPPER.readTree(resp);
            if (!"success".equalsIgnoreCase(root.path("status").asText())) return;
            this.speedBotHistoryJson = root.has("history") ? root.get("history").toString() : "[]";
            this.speedBotStateJson = root.has("currentState") ? root.get("currentState").toString() : "{}";
            this.speedBotSignalsJson = root.has("signals") ? root.get("signals").toString() : "[]";
            this.speedBotActiveTradesJson = root.has("activeTrades") ? root.get("activeTrades").toString() : "[]";
            this.speedBotRealTradesJson = root.has("realTrades") ? root.get("realTrades").toString() : "[]";
            JsonNode bm = root.path("backtestMetrics");
            SignalBacktestMetricsDto m = new SignalBacktestMetricsDto();
            m.setTotalTrades(bm.path("totalTrades").asInt(0)); m.setWinningTrades(bm.path("winningTrades").asInt(0));
            m.setLosingTrades(bm.path("losingTrades").asInt(0)); m.setWinRate(bm.path("winRate").asDouble(0.0));
            m.setNetProfit(bm.path("netProfit").asDouble(0.0)); m.setProfitFactor(bm.path("profitFactor").asDouble(0.0));
            m.setMaxDrawdown(bm.path("maxDrawdownPct").asDouble(0.0)); m.setTotalReturnPct(bm.path("totalReturnPct").asDouble(0.0));
            applyStandardBtCapitalMetrics(m, bm, null);
            this.speedBotBtMetrics = m;
            List<SignalTradeDto> btList = new ArrayList<>();
            if (root.has("backtestTrades") && root.get("backtestTrades").isArray()) {
                for (JsonNode tn : root.get("backtestTrades")) {
                    SignalTradeDto td = new SignalTradeDto();
                    td.setDirection(tn.path("direction").asText("")); td.setEntryDate(tn.path("entryDate").asText(""));
                    td.setExitDate(tn.path("exitDate").asText("")); td.setEntryPriceA(tn.path("entryPriceA").asDouble(0.0));
                    td.setExitPriceA(tn.path("exitPriceA").asDouble(0.0)); td.setPipsA(tn.path("pipsA").asDouble(0.0));
                    double vp = tn.path("pnlUsd").asDouble(tn.path("pnl").asDouble(0.0)); td.setPnl(vp); td.setIsWin(vp >= 0.0);
                    td.setExitReason(tn.path("exitReason").asText("")); applyStandardBtTradeFields(td, tn); btList.add(td);
                }
            }
            this.speedBotBtTradesList = btList;
        } catch (Exception e) { log.warn("Error analizando SPEEDBOT: {}", e.getMessage()); }
    }

    public void calibrarAutoSpeedBot() { calibrarAutoStrategy("SPEEDBOT"); }

    public void closeSpeedBotManual(String sym) {
        if (isReadOnly() || this.selectedAccountId == null) return;
        try {
            java.util.Map<String, Object> p = new java.util.HashMap<>();
            p.put("symbol", sym != null ? sym : this.selectedSpeedBotPair);
            org.springframework.http.HttpHeaders h = new org.springframework.http.HttpHeaders(); h.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);
            OPTIMIZER_REST_TEMPLATE.postForEntity(backendUrl + "/api/v1/trades/close-speedbot/" + this.selectedAccountId, new org.springframework.http.HttpEntity<>(p, h), String.class);
            loadUserSpeedBotList(); loadSpeedBotActiveCycles(); analyzeSpeedBotPair();
        } catch (Exception e) { log.warn("Error cierre SPEEDBOT: {}", e.getMessage()); }
    }

    public void cerrarPosicionSpeedBotPorParam() {
        javax.faces.context.FacesContext fc = javax.faces.context.FacesContext.getCurrentInstance();
        String sym = fc != null ? fc.getExternalContext().getRequestParameterMap().get("closeSymbol") : null;
        closeSpeedBotManual((sym != null && !sym.trim().isEmpty()) ? sym.trim() : this.selectedSpeedBotPair);
    }


    // =========================================================================
    // HECHOS (TRADES REALES) REUTILIZABLE PARA VWAP, PATRON4H Y SPEEDBOT
    // =========================================================================
    private List<RealTradeItemDto> loadGenericRealTradesList(String strategyKey, String symbol, java.util.Date startDate, java.util.Date endDate) {
        List<RealTradeItemDto> out = new ArrayList<>();
        try {
            if (this.selectedAccountId == null) return out;
            java.text.SimpleDateFormat sdf = new java.text.SimpleDateFormat("yyyy-MM-dd");
            String dStart = startDate != null ? sdf.format(startDate) : sdf.format(new java.util.Date(System.currentTimeMillis() - 7L * 24 * 3600 * 1000));
            String dEnd = endDate != null ? sdf.format(endDate) : sdf.format(new java.util.Date());
            String symParam = (symbol != null && !symbol.trim().isEmpty()) ? java.net.URLEncoder.encode(symbol.trim(), "UTF-8") : "";
            String url = backendUrl + "/api/v1/trades/real-movimientos?symbolA=" + symParam + "&symbolB=" + symParam
                + "&idCuenta=" + this.selectedAccountId + "&strategy=" + strategyKey
                + "&startDate=" + dStart + "&endDate=" + dEnd;
            String resp = SHARED_REST_TEMPLATE.getForObject(url, String.class);
            if (resp == null || resp.isEmpty()) return out;
            JsonNode root = SHARED_MAPPER.readTree(resp);
            JsonNode tradesNode = root.path("trades");
            if (tradesNode.isArray()) {
                for (JsonNode tn : tradesNode) {
                    RealTradeItemDto it = new RealTradeItemDto();
                    it.setIdTrade(tn.path("idTrade").asInt(0));
                    it.setTradeNum(tn.path("tradeNum").asInt(0));
                    it.setCycleNum(tn.path("cycleNum").asInt(0));
                    it.setTicketId(tn.path("ticketId").asText(""));
                    it.setSymbol(tn.path("symbol").asText(""));
                    it.setDirection(tn.path("direction").asText(""));
                    it.setStatus(tn.path("status").asText(""));
                    it.setSize(tn.path("size").asDouble(0.0));
                    it.setEntryPrice(tn.path("entryPrice").asDouble(0.0));
                    it.setExitPrice(tn.path("exitPrice").asDouble(0.0));
                    it.setCommission(tn.path("commission").asDouble(0.0));
                    it.setNetPnl(tn.path("netPnl").asDouble(tn.path("pnl").asDouble(0.0)));
                    it.setOpenTime(tn.path("openTime").asText(""));
                    it.setCloseTime(tn.path("closeTime").asText(""));
                    it.setIsSubtotal(tn.path("isSubtotal").asBoolean(false));
                    it.setTradeCount(tn.path("tradeCount").asInt(0));
                    out.add(it);
                }
            }
        } catch (Exception e) {
            log.warn("Error cargando Hechos {}: {}", strategyKey, e.getMessage());
        }
        return out;
    }

    private java.util.Date vwapRealTradesStartDate = new java.util.Date(System.currentTimeMillis() - 7L * 24 * 3600 * 1000);
    private java.util.Date vwapRealTradesEndDate = new java.util.Date();
    private List<RealTradeItemDto> vwapRealTradesList = new ArrayList<>();
    public java.util.Date getVwapRealTradesStartDate() { return vwapRealTradesStartDate; }
    public void setVwapRealTradesStartDate(java.util.Date d) { this.vwapRealTradesStartDate = d; }
    public java.util.Date getVwapRealTradesEndDate() { return vwapRealTradesEndDate; }
    public void setVwapRealTradesEndDate(java.util.Date d) { this.vwapRealTradesEndDate = d; }
    public List<RealTradeItemDto> getVwapRealTradesList() { return vwapRealTradesList; }
    public void loadVwapRealTradesMovimientos() { this.vwapRealTradesList = loadGenericRealTradesList("VWAP", this.selectedVwapPair, this.vwapRealTradesStartDate, this.vwapRealTradesEndDate); }
    public void onVwapTabChange(org.primefaces.event.TabChangeEvent<?> event) { loadVwapRealTradesMovimientos(); }

    private java.util.Date patron4hRealTradesStartDate = new java.util.Date(System.currentTimeMillis() - 7L * 24 * 3600 * 1000);
    private java.util.Date patron4hRealTradesEndDate = new java.util.Date();
    private List<RealTradeItemDto> patron4hRealTradesList = new ArrayList<>();
    public java.util.Date getPatron4hRealTradesStartDate() { return patron4hRealTradesStartDate; }
    public void setPatron4hRealTradesStartDate(java.util.Date d) { this.patron4hRealTradesStartDate = d; }
    public java.util.Date getPatron4hRealTradesEndDate() { return patron4hRealTradesEndDate; }
    public void setPatron4hRealTradesEndDate(java.util.Date d) { this.patron4hRealTradesEndDate = d; }
    public List<RealTradeItemDto> getPatron4hRealTradesList() { return patron4hRealTradesList; }
    public void loadPatron4hRealTradesMovimientos() { this.patron4hRealTradesList = loadGenericRealTradesList("PATRON4H", this.selectedPatron4hPair, this.patron4hRealTradesStartDate, this.patron4hRealTradesEndDate); }
    public void onPatron4hTabChange(org.primefaces.event.TabChangeEvent<?> event) { loadPatron4hRealTradesMovimientos(); }

    private java.util.Date speedBotRealTradesStartDate = new java.util.Date(System.currentTimeMillis() - 7L * 24 * 3600 * 1000);
    private java.util.Date speedBotRealTradesEndDate = new java.util.Date();
    private List<RealTradeItemDto> speedBotRealTradesList = new ArrayList<>();
    public java.util.Date getSpeedBotRealTradesStartDate() { return speedBotRealTradesStartDate; }
    public void setSpeedBotRealTradesStartDate(java.util.Date d) { this.speedBotRealTradesStartDate = d; }
    public java.util.Date getSpeedBotRealTradesEndDate() { return speedBotRealTradesEndDate; }
    public void setSpeedBotRealTradesEndDate(java.util.Date d) { this.speedBotRealTradesEndDate = d; }
    public List<RealTradeItemDto> getSpeedBotRealTradesList() { return speedBotRealTradesList; }
    public void loadSpeedBotRealTradesMovimientos() { this.speedBotRealTradesList = loadGenericRealTradesList("SPEEDBOT", this.selectedSpeedBotPair, this.speedBotRealTradesStartDate, this.speedBotRealTradesEndDate); }
    public void onSpeedBotTabChange(org.primefaces.event.TabChangeEvent<?> event) { loadSpeedBotRealTradesMovimientos(); }

}
