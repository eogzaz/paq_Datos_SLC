# 🪐 paq_Datos_SLC

**Paquete de Python para descarga, limpieza y preparación de datos fotométricos de cuerpos menores del Sistema Solar para análisis de Curvas de Luz Seculares (SLC).**

Integra automáticamente observaciones del **Minor Planet Center (MPC)** y **COBS**, junto con efemérides de **JPL Horizons**, para producir datasets listos para análisis fotométrico y detección de actividad cometaria.

---

## ✨ Características principales

- 📡 Descarga automática de observaciones desde:
  - Minor Planet Center (MPC)
  - COBS (Comet Observation Database)
- 🛰️ Consulta de efemérides desde NASA JPL Horizons
- 🎨 Corrección fotométrica a banda V (cuando es necesario)
- 🌞 Cálculo de:
  - Distancias heliocéntrica y geocéntrica
  - Ángulo de fase
  - Magnitudes absolutas m(1,1,0)
  - Tiempo relativo al perihelio
- 📊 Salida final en **DataFrame listo para análisis SLC**
- 🧪 Diseñado para investigación en:
  - Asteroides activos
  - Cometas
  - Objetos del continuo asteroide–cometa

---

## 📦 Instalación

### Desde GitHub (recomendado por ahora)

```bash
pip install git+https://github.com/eogzaz/paq_Datos_SLC.git
```

### Instalación local (modo desarrollo)

```bash
git clone https://github.com/eogzaz/paq_Datos_SLC.git
cd paq_Datos_SLC
pip install -e .
```

Requiere Python ≥ 3.9

---

## 🚀 Uso rápido

### 🔹 Ejemplo 1 — Asteroide (MPC + Horizons)

```python
from paq_Datos_SLC import DATA

slc = DATA()

df = slc.datos_SLC(
    selected_object="433",        # número o nombre
    start_date="2010-01-01",
    end_date="2025-01-01",
    object_type="Asteroide",
)

print(df.head())
```

---

### 🔹 Ejemplo 2 — Cometa (COBS + Horizons)

```python
from paq_Datos_SLC import DATA

slc = DATA()

df = slc.datos_SLC_COBS(
    comet_name="C/2023 A3",
    start_date="2024-01-01",
    end_date="2025-01-01"
)

print(df.head())
```

---

## 📊 Output del DataFrame

El paquete devuelve un DataFrame listo para análisis fotométrico:

| Columna | Descripción |
|--------|-------------|
| `Anio`, `Mes`, `Dia` | Fecha de observación |
| `r` | Distancia heliocéntrica (AU) |
| `Delta` | Distancia geocéntrica (AU) |
| `Fase` | Ángulo de fase |
| `Magn_obs` | Magnitud observada (corregida a V si aplica) |
| `Magn_redu` | Magnitud reducida m(1,1,α) |
| `t-Tq` | Días respecto al perihelio |

Ideal para:
- Diagramas de fase
- SLC
- Búsqueda de actividad cometaria débil
- Análisis del continuo asteroide–cometa

---

## 🧠 Aplicaciones científicas

Este paquete fue desarrollado como parte de investigaciones sobre:

- Curvas de Luz Seculares (SLC)
- Detección de actividad cometaria débil
- Asteroides activos
- Distribución de volátiles en el Sistema Solar

Ideal para integrarse con pipelines de análisis en Python, Jupyter o Streamlit.

---

## ⚠️ Limitaciones actuales

- Dependencia de disponibilidad de APIs externas (MPC, JPL, COBS)
- Correcciones fotométricas por banda son aproximadas

---

## 🛠️ Roadmap (en desarrollo)

- [ ] Publicación en PyPI  
- [ ] Documentación completa tipo API  
- [ ] Tests automáticos (pytest)  
- [ ] CI/CD en GitHub Actions  
- [ ] Integración directa con plots SLC   

---


## 👨‍💻 Autor

**Emiliano Gómez**  
Astronomía — Universidad de Antioquia  
Investigación: asteroides activos y curvas de luz seculares  

GitHub: https://github.com/eogzaz  

