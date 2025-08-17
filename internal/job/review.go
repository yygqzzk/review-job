package job

import (
	"context"
	"encoding/json"

	"github.com/elastic/go-elasticsearch/v8"
	"github.com/go-kratos/kratos/v2/log"
	"github.com/segmentio/kafka-go"
	"github.com/yygqzzk/review-job/internal/conf"
)

var (
	topic2Index = make(map[string]string)
)

// 评价数据流处理任务
type JobWorker struct {
	logger      *log.Helper
	kafkaReader *kafka.Reader
	es          *ESClient
}

func NewJobWorker(kafkaReader *kafka.Reader, es *ESClient, logger log.Logger) *JobWorker {
	for idx, topic := range kafkaReader.Config().GroupTopics {
		topic2Index[topic] = es.indexes[idx]
	}
	return &JobWorker{
		logger:      log.NewHelper(logger),
		kafkaReader: kafkaReader,
		es:          es,
	}
}

type ESClient struct {
	*elasticsearch.TypedClient
	indexes []string
}

func NewESClient(cfg *conf.Elasticsearch) *ESClient {
	esCfg := elasticsearch.Config{
		Addresses: cfg.Addresses,
	}
	client, err := elasticsearch.NewTypedClient(esCfg)
	if err != nil {
		panic(err)
	}
	for _, index := range cfg.Indexes {
		topic2Index[index] = index
	}
	return &ESClient{
		TypedClient: client,
		indexes:     cfg.Indexes,
	}
}

func NewKafkaReader(cfg *conf.Kafka) *kafka.Reader {
	return kafka.NewReader(kafka.ReaderConfig{
		Brokers:     cfg.Brokers,
		GroupID:     cfg.GroupId,
		GroupTopics: cfg.Topics,
	})
}

type Msg struct {
	Type     string `json:"type"`
	Database string `json:"database"`
	Table    string `json:"table"`
	IsDdl    bool   `json:"isDdl"`
	Data     []map[string]any
}

// kratos程序启动后会调用Start方法，执行定时任务
func (j *JobWorker) Start(ctx context.Context) (err error) {
	// 从kafka中获取mysql数据变更消息
	j.logger.WithContext(ctx).Info("job worker start ... ")

	// 接收消息
	for {
		select {
		case <-ctx.Done():
			j.logger.WithContext(ctx).Info("job worker has been canceled ... ")
			return nil
		default:
			m, err := j.kafkaReader.ReadMessage(ctx)
			if err != nil {
				j.logger.WithContext(ctx).Errorf("kafka read message failed, err:%v\n", err)
				break
			}
			j.logger.WithContext(ctx).Debugf("message at topic/partition/offset %v/%v/%v: %s = %s\n", m.Topic, m.Partition, m.Offset, string(m.Key), string(m.Value))

			// 将数据写入ES
			msg := new(Msg)
			err = json.Unmarshal(m.Value, msg)
			if err != nil {
				j.logger.WithContext(ctx).Errorf("json unmarshal failed, err:%v\n", err)
				continue
			}
			index := topic2Index[m.Topic]
			switch msg.Type {
			case "INSERT":
				for _, data := range msg.Data {
					j.indexDocument(ctx, index, data)
				}
				j.logger.WithContext(ctx).Debugf("insert message: %v\n", msg)
			case "UPDATE":
				for _, data := range msg.Data {
					j.updateDocument(ctx, index, data)
				}
				j.logger.WithContext(ctx).Debugf("update message: %v\n", msg)
			default:
				j.logger.WithContext(ctx).Debugf("unknown message: %v\n", msg)
			}
		}

	}
}

// kratos程序关闭后调用
func (j *JobWorker) Stop(ctx context.Context) error {
	j.logger.WithContext(ctx).Info("job worker stop ... ")
	j.kafkaReader.Close()
	return nil
}

// indexDocument 索引文档
func (j *JobWorker) indexDocument(ctx context.Context, index string, data map[string]any) {
	reviewId := data["review_id"].(string)
	// 添加文档
	resp, err := j.es.Index(index).
		Id(reviewId).
		Document(data).
		Do(ctx)
	if err != nil {
		j.logger.WithContext(ctx).Errorf("indexing document failed, err:%v\n", err)
		return
	}
	j.logger.WithContext(ctx).Debugf("result:%#v\n", resp.Result)
}

// updateDocument 更新文档
func (j *JobWorker) updateDocument(ctx context.Context, index string, data map[string]any) {
	reviewId := data["review_id"].(string)
	resp, err := j.es.Update(index, reviewId).
		Doc(data). // 使用结构体变量更新
		Do(ctx)
	if err != nil {
		j.logger.WithContext(ctx).Errorf("update document failed, err:%v\n", err)
		return
	}
	j.logger.WithContext(ctx).Debugf("result:%v\n", resp.Result)
}
