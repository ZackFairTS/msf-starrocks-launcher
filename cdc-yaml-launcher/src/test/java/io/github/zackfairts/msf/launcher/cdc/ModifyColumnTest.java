package io.github.zackfairts.msf.launcher.cdc;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.junit.jupiter.api.Test;

class ModifyColumnTest {

    private static List<String> one(String definition) {
        return Collections.singletonList(definition);
    }

    @Test
    void keepsTheDefaultOfTheTargetColumn() {
        // "Can not change default value" on StarRocks without the DEFAULT clause
        assertEquals(one("`level` BIGINT NOT NULL DEFAULT \"1\""),
                ModifyColumn.definitions("level", "BIGINT", false, false, "1", "int", ""));
        assertEquals(one("`status` VARCHAR(96) NOT NULL DEFAULT \"\""),
                ModifyColumn.definitions("status", "VARCHAR(96)", false, false, "", "varchar", null));
    }

    @Test
    void neverTurnsANullableColumnIntoNotNull() {
        // lenient mode adds columns as nullable; the source column is NOT NULL
        assertEquals(one("`tag` VARCHAR(192) NULL DEFAULT \"none\""),
                ModifyColumn.definitions("tag", "VARCHAR(192)", false, true, "none", "varchar", null));
    }

    @Test
    void aNotNullColumnMayBecomeNullable() {
        assertEquals(one("`n` BIGINT NULL"), ModifyColumn.definitions("n", "BIGINT", true, false, null, "int", null));
    }

    @Test
    void columnsWithoutDefaultGetNoDefaultClause() {
        assertEquals(one("`note` VARCHAR(1500) NULL"),
                ModifyColumn.definitions("note", "VARCHAR(1500)", true, true, null, "varchar", null));
    }

    @Test
    void escapesDefaultAndComment() {
        assertEquals(one("`f` VARCHAR(60) NOT NULL DEFAULT \"its \\\"q\\\" \\\\ end\" COMMENT \"备注 \\\"x\\\"\""),
                ModifyColumn.definitions("f", "VARCHAR(60)", false, false, "its \"q\" \\ end", "varchar", "备注 \"x\""));
        assertEquals(one("`a``b` INT NULL"), ModifyColumn.definitions("a`b", "INT", true, true, null, null, null));
    }

    @Test
    void aTimestampDefaultIsAnExpressionOnlyOnADatetimeColumn() {
        assertEquals(Arrays.asList("`c` DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP", "`c` DATETIME NOT NULL DEFAULT \"CURRENT_TIMESTAMP\""),
                ModifyColumn.definitions("c", "DATETIME", false, false, "CURRENT_TIMESTAMP", "datetime", null));
        assertEquals("`c` DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP",
                ModifyColumn.definitions("c", "DATETIME", false, false, "current_timestamp", "DATETIME", null).get(0));
        // on a text column the same words are a string first
        assertEquals(Arrays.asList("`s` VARCHAR(90) NULL DEFAULT \"CURRENT_TIMESTAMP\"", "`s` VARCHAR(90) NULL DEFAULT CURRENT_TIMESTAMP"),
                ModifyColumn.definitions("s", "VARCHAR(90)", true, true, "CURRENT_TIMESTAMP", "varchar", null));
        // a text that only looks similar stays a string
        assertEquals(one("`s` VARCHAR(40) NULL DEFAULT \"CURRENT_TIMESTAMP now\""),
                ModifyColumn.definitions("s", "VARCHAR(40)", true, true, "CURRENT_TIMESTAMP now", "varchar", null));
    }

    @Test
    void aFunctionDefaultIsTriedAsExpressionThenAsString() {
        assertEquals(Arrays.asList("`u` VARCHAR(36) NOT NULL DEFAULT (uuid())", "`u` VARCHAR(36) NOT NULL DEFAULT \"uuid()\""),
                ModifyColumn.definitions("u", "VARCHAR(36)", false, false, "uuid()", "varchar", null));
    }
}
