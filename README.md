# synq

Go пакет для работы с примитивами асинхронности и concurrent programming.

## Установка

```bash
go get github.com/aredoff/synq
```

## Примитивы

### Queue

Thread-safe очередь с поддержкой приоритетов и graceful shutdown.

**Основные возможности:**
- Приоритетная очередь через интерфейс `Prioritized`
- Блокирующие операции чтения с `Next()`
- Graceful shutdown с `Drain()` и `Close()`
- Context-aware операции

```go
ctx := context.Background()
q := synq.NewQueue(ctx)

// Добавление элементов
q.Push("item1", "item2")

// Блокирующее чтение
item, ok := q.Next()
if ok {
    fmt.Println("Получен:", item)
}

// Graceful shutdown
q.Drain(5 * time.Second)
q.Close()
```

### Map

Generic thread-safe map с RWMutex для concurrent доступа.

**Основные возможности:**
- Generic типы для ключей и значений
- Итерация с snapshot подходом
- Atomic операции Load/Store/Delete
- Копирование данных

```go
m := synq.NewMap[string, int]()

// Операции с данными
m.Store("key1", 42)
value, ok := m.Load("key1")

// Итерация
m.Iter(func(key string, value int) bool {
    fmt.Printf("%s: %d\n", key, value)
    return true // продолжить
})
```

### LinkedBuffer

Linked list буфер с поддержкой io.Writer/io.Reader интерфейсов.

**Основные возможности:**
- Автоматическое управление размером с drain стратегией  
- Random access через `ReadAt()`
- Stream операции через `Write()`/`NewReader()`
- Thread-safe операции

```go
buf := synq.NewLinkedBuffer(1024)

// Запись данных
buf.Write([]byte("hello"))
buf.Append([]byte(" world"))

// Чтение
reader := buf.NewReader()
data, _ := io.ReadAll(reader)
fmt.Println(string(data)) // "hello world"
```

### TTLCache

Generic кэш с автоматическим истечением времени жизни записей.

**Основные возможности:**
- Настраиваемое время жизни записей
- Автоматическая очистка expired записей
- Generic типы
- Background cleanup goroutine

```go
cache := synq.NewTTLCache[string, string](
    5*time.Minute,  // TTL
    1*time.Minute,  // cleanup interval
)

cache.Store("key", "value")
value, ok := cache.Load("key")

// Продление времени жизни
cache.Renew("key")

// Остановка background процесса
cache.Stop()
```

## Интерфейсы

### Prioritized

Интерфейс для элементов с приоритетом в Queue:

```go
type Prioritized interface {
    QueuePriority() int
}
```

Элементы с меньшим значением приоритета обрабатываются первыми.

## Ошибки

Пакет определяет следующие ошибки:

- `ErrQueueClosed` - операция с закрытой очередью
- `ErrQueueDraining` - попытка добавления во время drain
- `ErrNegativeOffset` - негативный offset при чтении буфера
- `ErrPayloadTooLarge` - превышение размера буфера

## Лицензия

MIT License. См. [LICENSE](LICENSE) файл.