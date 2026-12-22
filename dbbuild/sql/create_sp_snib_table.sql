CREATE TABLE IF NOT EXISTS sp_snib (
    spid bigserial PRIMARY KEY,
    reinovalido text,
    phylumdivisionvalido text,
    clasevalida text,
    ordenvalido text,
    familiavalida text,
    generovalido text,
    especievalidabusqueda text,
    validadoterceros smallint,
    especieepiteto text,
    subgenero text,
    nombreinfra text,
    idcat text,
    idbacktax integer,
    idnombrecatvalido text
);

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint WHERE conname = 'uq_sp_snib_tax'
    ) THEN
        ALTER TABLE sp_snib
        ADD CONSTRAINT uq_sp_snib_tax UNIQUE (
            reinovalido, phylumdivisionvalido, clasevalida, ordenvalido,
            familiavalida, generovalido, especievalidabusqueda
        );
    END IF;
END$$;

-- especievalidabusqueda en snib ya es el binomio (ver snib_nombre_functions.sql),
-- así que cada especie aparece una sola vez aunque tenga registros de varias
-- subespecies. El subgénero se toma de sus registros (max: casi siempre hay
-- uno solo; si el SNIB trae dos, se queda uno).
INSERT INTO sp_snib (
    reinovalido, phylumdivisionvalido, clasevalida, ordenvalido,
    familiavalida, generovalido, especievalidabusqueda, subgenero
)
SELECT
    COALESCE(reinovalido,''),
    COALESCE(phylumdivisionvalido,''),
    COALESCE(clasevalida,''),
    COALESCE(ordenvalido,''),
    COALESCE(familiavalida,''),
    COALESCE(generovalido,''),
    COALESCE(especievalidabusqueda,''),
    COALESCE(max(NULLIF(subgenerovalido,'')),'')
FROM snib
GROUP BY 1, 2, 3, 4, 5, 6, 7
ON CONFLICT ON CONSTRAINT uq_sp_snib_tax DO NOTHING;

UPDATE sp_snib SET validadoterceros = 1 WHERE validadoterceros IS NULL;

-- epíteto = binomio sin el género (en híbridos queda 'x epiteto');
-- nombreinfra queda vacío porque sp_snib ya no tiene filas por subespecie.
UPDATE sp_snib
SET
  especieepiteto = CASE
      WHEN especievalidabusqueda LIKE 'x %' OR especievalidabusqueda LIKE '× %'
          THEN btrim(substring(especievalidabusqueda FROM '^\S+\s+\S+\s+(.*)$'))
      ELSE COALESCE(btrim(substring(especievalidabusqueda FROM '^\S+\s+(.*)$')), '') END,
  subgenero = COALESCE(subgenero, ''),
  nombreinfra = ''
WHERE especieepiteto IS NULL OR subgenero IS NULL OR nombreinfra IS NULL;

CREATE INDEX IF NOT EXISTS idx_sp_snib_spid ON sp_snib(spid);
CREATE INDEX IF NOT EXISTS idx_sp_snib_idcat ON sp_snib(idcat);
