// 建库脚本程序（MySQL 版）
// Command mysqlinit 把 sql/mysql/*.sql 中的全部建表脚本幂等地应用到目标 MySQL 8 库。
// 所有脚本均为 CREATE TABLE IF NOT EXISTS（索引/约束内联），重复执行无副作用，
// 不删除/不修改已有数据，也不修补已存在的表（MySQL 侧为新建库，无存量补列场景）。
//
// 与 scripts/dbinit 的区别：dbinit 重建集成测试模板库 test_template（旧版 DDL，
// 走 test/testdb，迁移变更后需重跑）；mysqlinit 面向 MySQL 8 生产/开发库的
// 首次建表与结构同步。两套 DDL 分别见 sql/（旧版，测试用）与 sql/mysql/（MySQL 8）。
//
// 用法：
//
//	go run ./scripts/mysqlinit -url "user:pass@tcp(host:3306)/db?charset=utf8mb4&parseTime=true"
//	MYSQL_URL=... go run ./scripts/mysqlinit
//	go run ./scripts/mysqlinit -dir sql/mysql -url ...
//
// 连接串为 go-sql-driver DSN 格式（与 config.database.mysql.url 一致）。
package main

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"

	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

func main() {
	var url, dir string
	flag.StringVar(&url, "url", os.Getenv("MYSQL_URL"), "MySQL DSN（go-sql-driver 格式），默认取环境变量 MYSQL_URL")
	flag.StringVar(&dir, "dir", "sql/mysql", "建表脚本目录（相对仓库根目录）")
	flag.Parse()

	if url == "" {
		fmt.Fprintln(os.Stderr, "mysqlinit 失败: 缺少连接串（-url 或环境变量 MYSQL_URL）")
		os.Exit(1)
	}

	if err := run(url, dir); err != nil {
		fmt.Fprintln(os.Stderr, "mysqlinit 失败:", err)
		os.Exit(1)
	}
}

func run(url, dir string) error {
	db, err := gorm.Open(mysql.Open(url), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	if err != nil {
		return fmt.Errorf("连接 MySQL 失败: %w", err)
	}

	sqldb, err := db.DB()
	if err != nil {
		return fmt.Errorf("获取连接池失败: %w", err)
	}
	defer func() { _ = sqldb.Close() }()

	root := projectRoot()
	if !filepath.IsAbs(dir) {
		dir = filepath.Join(root, dir)
	}
	files, err := filepath.Glob(filepath.Join(dir, "*.sql"))
	if err != nil {
		return fmt.Errorf("扫描建表脚本失败 %s: %w", dir, err)
	}
	if len(files) == 0 {
		return fmt.Errorf("未找到建表脚本，目录: %s", dir)
	}
	sort.Strings(files)

	total := 0
	for _, f := range files {
		raw, err := os.ReadFile(f)
		if err != nil {
			return fmt.Errorf("读取建表脚本失败 %s: %w", f, err)
		}
		stmts := splitStatements(string(raw))
		for i, stmt := range stmts {
			if err := db.Exec(stmt).Error; err != nil {
				return fmt.Errorf("执行建表脚本失败 %s 第 %d 条语句: %w\nSQL: %s", filepath.Base(f), i+1, err, stmt)
			}
		}
		total += len(stmts)
		fmt.Printf("✔ %s (%d 条语句)\n", filepath.Base(f), len(stmts))
	}
	fmt.Printf("✔ 建表完成: %d 个脚本 / %d 条语句\n", len(files), total)
	return nil
}

// projectRoot 通过当前源文件位置向上定位仓库根目录，避免依赖运行时的工作目录。
func projectRoot() string {
	_, file, _, _ := runtime.Caller(0)
	return filepath.Clean(filepath.Join(filepath.Dir(file), "../.."))
}

// splitStatements 按分号拆分 SQL，并丢弃仅含注释/空白的片段。
// 扫描器感知单引号/双引号字符串与注释（-- / # / /* */）：
// 与 test/testdb.splitStatements（旧版 DDL 拆分器）不同，本目录脚本不含 PL 函数体
// （MySQL 版无触发器/存储过程），故无需美元引用处理。
func splitStatements(raw string) []string {
	var out []string
	var b strings.Builder
	var inSingle, inDouble, inLineComment, inBlockComment bool

	flush := func() {
		stmt := strings.TrimSpace(b.String())
		if strings.TrimSpace(stripComments(stmt)) != "" {
			out = append(out, stmt)
		}
		b.Reset()
	}

	for i := 0; i < len(raw); i++ {
		ch := raw[i]

		// 结构内部：逐字符累积，只认各自的结束符
		switch {
		case inLineComment:
			b.WriteByte(ch)
			if ch == '\n' {
				inLineComment = false
			}
		case inBlockComment:
			b.WriteByte(ch)
			if ch == '*' && i+1 < len(raw) && raw[i+1] == '/' {
				b.WriteByte(raw[i+1])
				i++
				inBlockComment = false
			}
		case inSingle:
			b.WriteByte(ch)
			if ch == '\\' && i+1 < len(raw) { // MySQL 默认转义模式：\X 原样保留
				b.WriteByte(raw[i+1])
				i++
			} else if ch == '\'' {
				if i+1 < len(raw) && raw[i+1] == '\'' { // '' 转义引号
					b.WriteByte('\'')
					i++
				} else {
					inSingle = false
				}
			}
		case inDouble:
			b.WriteByte(ch)
			if ch == '"' {
				inDouble = false
			}
		default:
			// 顶层：识别各结构起点与语句分隔符
			switch {
			case ch == '-' && i+1 < len(raw) && raw[i+1] == '-':
				b.WriteByte(ch)
				inLineComment = true
			case ch == '#':
				b.WriteByte(ch)
				inLineComment = true
			case ch == '/' && i+1 < len(raw) && raw[i+1] == '*':
				b.WriteByte(ch)
				inBlockComment = true
			case ch == '\'':
				b.WriteByte(ch)
				inSingle = true
			case ch == '"':
				b.WriteByte(ch)
				inDouble = true
			case ch == ';':
				flush()
			default:
				b.WriteByte(ch)
			}
		}
	}
	flush()
	return out
}

// stripComments 去掉注释与空白后判断语句是否非空（仅用于跳过纯注释片段）。
func stripComments(stmt string) string {
	var b strings.Builder
	var inLine, inBlock bool
	for i := 0; i < len(stmt); i++ {
		ch := stmt[i]
		switch {
		case inLine:
			if ch == '\n' {
				inLine = false
				b.WriteByte(ch)
			}
		case inBlock:
			if ch == '*' && i+1 < len(stmt) && stmt[i+1] == '/' {
				inBlock = false
				i++
			}
		case ch == '-' && i+1 < len(stmt) && stmt[i+1] == '-':
			inLine = true
		case ch == '#':
			inLine = true
		case ch == '/' && i+1 < len(stmt) && stmt[i+1] == '*':
			inBlock = true
		default:
			b.WriteByte(ch)
		}
	}
	return b.String()
}
