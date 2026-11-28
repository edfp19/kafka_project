"""Pruebas unitarias sobre la transformación calcular_resumen."""

import unittest
from pyspark.sql import SparkSession
from procesar_pases import ESQUEMA, calcular_resumen


class TestCalculoPases(unittest.TestCase):
    """Casos de validación para intentos, aciertos, precisión y deduplicación."""

    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("test-calculo-pases")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.ui.showConsoleProgress", "false")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("WARN")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def _evaluar(self, filas):
        df = self.spark.createDataFrame(filas, schema=ESQUEMA)
        res = calcular_resumen(df).orderBy("jugador").collect()
        return [
            (r.jugador, r.ultimo_minuto, r.intentados, r.acertados, r.precision_pct)
            for r in res
        ]

    def test_tres_pases_jugador_8(self):
        filas = [(8, 4, True), (8, 9, False), (8, 15, True)]
        self.assertEqual(self._evaluar(filas), [(8, 15, 3, 2, 66.7)])

    def test_cuatro_pases_jugador_8(self):
        filas = [(8, 4, True), (8, 9, False), (8, 15, True), (8, 22, True)]
        self.assertEqual(self._evaluar(filas), [(8, 22, 4, 3, 75.0)])

    def test_unico_pase_fallido_da_cero(self):
        filas = [(8, 10, False)]
        self.assertEqual(self._evaluar(filas), [(8, 10, 1, 0, 0.0)])

    def test_dos_jugadores_en_filas_separadas(self):
        filas = [(8, 4, True), (10, 5, False)]
        self.assertEqual(
            self._evaluar(filas),
            [(8, 4, 1, 1, 100.0), (10, 5, 1, 0, 0.0)],
        )

    def test_pase_duplicado_no_cuenta_doble(self):
        filas = [(8, 4, True), (8, 4, True), (8, 9, False), (8, 15, True)]
        self.assertEqual(self._evaluar(filas), [(8, 15, 3, 2, 66.7)])


if __name__ == "__main__":
    unittest.main(verbosity=2)
