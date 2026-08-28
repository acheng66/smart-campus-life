-- RAG 离线评测种子资料（MySQL）。
--
-- 目的：
-- 1. 为多个校园商户补充可回答的知识资料，验证跨商铺 Metadata Filter；
-- 2. 刻意加入相似店名、相似业务词和否定说明，形成 BM25/Reranker 的 hard negatives；
-- 3. 文档直接处于已发布状态，并写入 Outbox 任务，由现有异步链路同步到 pgvector 与 Elasticsearch。
--
-- 本脚本可重复执行。file_hash 是稳定的 fixture 标识，只会覆盖本脚本创建的文档和切片。

START TRANSACTION;

-- 通用写法：先按稳定 hash upsert 文档，再重建该 fixture 对应的三个切片。

SET @fixture_hash = SHA2('rag-benchmark:shop-1-dining-guide:v1', 256);
INSERT INTO tb_shop_knowledge_document
    (shop_id, uploader_id, title, original_name, storage_key, mime_type, file_size, file_hash,
     version, status, chunk_count, error_message)
VALUES
    (1, 1, '一食堂风味窗口到店与用餐说明', 'shop-1-dining-guide.md',
     'benchmark-fixtures/shop-1-dining-guide.md', 'text/markdown', 1, @fixture_hash, 1, 3, 3, NULL)
ON DUPLICATE KEY UPDATE title = VALUES(title), version = 1, status = 3, chunk_count = 3,
    error_message = NULL, update_time = CURRENT_TIMESTAMP;
SET @fixture_doc_id = (SELECT id FROM tb_shop_knowledge_document WHERE shop_id = 1 AND file_hash = @fixture_hash);
DELETE FROM tb_shop_knowledge_chunk WHERE document_id = @fixture_doc_id;
INSERT INTO tb_shop_knowledge_chunk
    (document_id, shop_id, document_version, chunk_no, title, section_title, content, content_hash)
VALUES
    (@fixture_doc_id, 1, 1, 0, '一食堂风味窗口到店与用餐说明', '位置与供餐时段',
     '一食堂风味窗口位于一食堂一层东侧。早餐供应时间为 06:30 至 09:00，午餐为 10:30 至 13:30，晚餐为 16:30 至 20:30。20:30 是窗口结束营业时间，不要与北苑烤肉饭的 21:30 混淆。',
     SHA2(CONCAT(@fixture_doc_id, ':0:一食堂位置供餐'), 256)),
    (@fixture_doc_id, 1, 1, 1, '一食堂风味窗口到店与用餐说明', '餐品与过敏原',
     '窗口常见品类为米饭、热汤和现炒配菜，当日菜单与价格以现场电子屏为准。部分酱汁可能含大豆、小麦或芝麻，后厨也会处理鸡蛋和乳制品；过敏用户必须在点餐前向工作人员确认，资料不能作无过敏原保证。',
     SHA2(CONCAT(@fixture_doc_id, ':1:一食堂过敏原'), 256)),
    (@fixture_doc_id, 1, 1, 2, '一食堂风味窗口到店与用餐说明', '打包与优惠边界',
     '窗口支持堂食和普通打包，是否停止接单以现场客流为准。知识资料不记录实时优惠券库存、领取资格或核销状态；用户询问满减券、代金券时必须调用平台实时优惠券工具，不得依据本文承诺可以领取。',
     SHA2(CONCAT(@fixture_doc_id, ':2:一食堂打包优惠'), 256));
INSERT INTO tb_knowledge_index_task
    (document_id, document_version, task_type, status, retry_count, next_retry_time)
VALUES (@fixture_doc_id, 1, 'UPSERT', 'PENDING', 0, NOW());

SET @fixture_hash = SHA2('rag-benchmark:shop-2-grill-guide:v1', 256);
INSERT INTO tb_shop_knowledge_document
    (shop_id, uploader_id, title, original_name, storage_key, mime_type, file_size, file_hash,
     version, status, chunk_count, error_message)
VALUES
    (2, 1, '北苑烤肉饭口味与点餐说明', 'shop-2-grill-guide.md',
     'benchmark-fixtures/shop-2-grill-guide.md', 'text/markdown', 1, @fixture_hash, 1, 3, 3, NULL)
ON DUPLICATE KEY UPDATE title = VALUES(title), version = 1, status = 3, chunk_count = 3,
    error_message = NULL, update_time = CURRENT_TIMESTAMP;
SET @fixture_doc_id = (SELECT id FROM tb_shop_knowledge_document WHERE shop_id = 2 AND file_hash = @fixture_hash);
DELETE FROM tb_shop_knowledge_chunk WHERE document_id = @fixture_doc_id;
INSERT INTO tb_shop_knowledge_chunk
    (document_id, shop_id, document_version, chunk_no, title, section_title, content, content_hash)
VALUES
    (@fixture_doc_id, 2, 1, 0, '北苑烤肉饭口味与点餐说明', '位置与营业时间',
     '北苑烤肉饭位于北苑生活区 1 号楼底商，营业时间为 10:30 至 21:30。它不在一食堂，也不是校园轻食实验室；用户查询北苑夜间烤肉饭时，应匹配本店而不是名称相近的餐饮商户。',
     SHA2(CONCAT(@fixture_doc_id, ':0:北苑位置营业'), 256)),
    (@fixture_doc_id, 2, 1, 1, '北苑烤肉饭口味与点餐说明', '辣度与配料调整',
     '烤肉饭可在下单时选择不辣、微辣或正常辣，能否去葱和更换配菜以当天备餐为准。基础酱汁可能含大豆、小麦和芝麻，不能向花生或其他严重过敏用户保证完全无交叉接触。',
     SHA2(CONCAT(@fixture_doc_id, ':1:北苑辣度配料'), 256)),
    (@fixture_doc_id, 2, 1, 2, '北苑烤肉饭口味与点餐说明', '取餐与实时信息',
     '高峰期采用取餐号叫号，预计等待时间属于实时信息。本文不提供当日库存、排队人数和秒杀券余量；相关问题应调用实时业务工具，不得把一食堂或轻食实验室的优惠规则套用到北苑烤肉饭。',
     SHA2(CONCAT(@fixture_doc_id, ':2:北苑取餐实时'), 256));
INSERT INTO tb_knowledge_index_task
    (document_id, document_version, task_type, status, retry_count, next_retry_time)
VALUES (@fixture_doc_id, 1, 'UPSERT', 'PENDING', 0, NOW());

SET @fixture_hash = SHA2('rag-benchmark:shop-4-coffee-guide:v1', 256);
INSERT INTO tb_shop_knowledge_document
    (shop_id, uploader_id, title, original_name, storage_key, mime_type, file_size, file_hash,
     version, status, chunk_count, error_message)
VALUES
    (4, 1, '图书馆咖啡角学习与饮品说明', 'shop-4-coffee-guide.md',
     'benchmark-fixtures/shop-4-coffee-guide.md', 'text/markdown', 1, @fixture_hash, 1, 3, 3, NULL)
ON DUPLICATE KEY UPDATE title = VALUES(title), version = 1, status = 3, chunk_count = 3,
    error_message = NULL, update_time = CURRENT_TIMESTAMP;
SET @fixture_doc_id = (SELECT id FROM tb_shop_knowledge_document WHERE shop_id = 4 AND file_hash = @fixture_hash);
DELETE FROM tb_shop_knowledge_chunk WHERE document_id = @fixture_doc_id;
INSERT INTO tb_shop_knowledge_chunk
    (document_id, shop_id, document_version, chunk_no, title, section_title, content, content_hash)
VALUES
    (@fixture_doc_id, 4, 1, 0, '图书馆咖啡角学习与饮品说明', '位置与学习规则',
     '图书馆咖啡角位于图书馆一层阅读区旁，营业时间 08:00 至 22:00。靠墙座位设有少量插座，插座先到先用且不接受占座预约；可进行轻声讨论，但不适合社团会议和外放音频。',
     SHA2(CONCAT(@fixture_doc_id, ':0:咖啡角学习规则'), 256)),
    (@fixture_doc_id, 4, 1, 1, '图书馆咖啡角学习与饮品说明', '饮品与过敏提示',
     '咖啡角提供含咖啡因饮品和部分无咖啡因饮品，牛奶、燕麦奶是否可选以当日菜单为准。制作区域会处理乳制品和坚果风味原料，不能提供完全无乳或无坚果的安全保证。这里不是学府奶茶铺，糖度选项不要跨店推断。',
     SHA2(CONCAT(@fixture_doc_id, ':1:咖啡角饮品过敏'), 256)),
    (@fixture_doc_id, 4, 1, 2, '图书馆咖啡角学习与饮品说明', '餐食与服务边界',
     '咖啡角以饮品和简易烘焙食品为主，不提供校园轻食实验室的完整轻食菜单，也不提供打印装订服务。饮品售罄、座位数量和优惠券属于实时状态，应以页面查询和现场为准。',
     SHA2(CONCAT(@fixture_doc_id, ':2:咖啡角服务边界'), 256));
INSERT INTO tb_knowledge_index_task
    (document_id, document_version, task_type, status, retry_count, next_retry_time)
VALUES (@fixture_doc_id, 1, 'UPSERT', 'PENDING', 0, NOW());

SET @fixture_hash = SHA2('rag-benchmark:shop-5-tea-guide:v1', 256);
INSERT INTO tb_shop_knowledge_document
    (shop_id, uploader_id, title, original_name, storage_key, mime_type, file_size, file_hash,
     version, status, chunk_count, error_message)
VALUES
    (5, 1, '学府奶茶铺饮品定制说明', 'shop-5-tea-guide.md',
     'benchmark-fixtures/shop-5-tea-guide.md', 'text/markdown', 1, @fixture_hash, 1, 3, 3, NULL)
ON DUPLICATE KEY UPDATE title = VALUES(title), version = 1, status = 3, chunk_count = 3,
    error_message = NULL, update_time = CURRENT_TIMESTAMP;
SET @fixture_doc_id = (SELECT id FROM tb_shop_knowledge_document WHERE shop_id = 5 AND file_hash = @fixture_hash);
DELETE FROM tb_shop_knowledge_chunk WHERE document_id = @fixture_doc_id;
INSERT INTO tb_shop_knowledge_chunk
    (document_id, shop_id, document_version, chunk_no, title, section_title, content, content_hash)
VALUES
    (@fixture_doc_id, 5, 1, 0, '学府奶茶铺饮品定制说明', '位置与营业时间',
     '学府奶茶铺位于校园东门服务街 12 号，营业时间 09:00 至 22:00。它与图书馆咖啡角都销售饮品，但本店位于东门生活区，查询图书馆内饮品店时不应返回本店。',
     SHA2(CONCAT(@fixture_doc_id, ':0:奶茶铺位置营业'), 256)),
    (@fixture_doc_id, 5, 1, 1, '学府奶茶铺饮品定制说明', '糖度与咖啡因',
     '多数现调茶饮可选全糖、七分糖、五分糖、三分糖或不另外加糖，但配料本身仍可能含糖。“不另外加糖”不等于零糖。茶底通常含咖啡因；是否可换燕麦奶、是否有无咖啡因饮品以当日菜单为准。',
     SHA2(CONCAT(@fixture_doc_id, ':1:奶茶糖度咖啡因'), 256)),
    (@fixture_doc_id, 5, 1, 2, '学府奶茶铺饮品定制说明', '过敏与优惠边界',
     '制作区会处理乳制品、椰制品和含坚果风味配料，严重过敏用户应现场确认。本文不保存买一送一或满减活动的实时状态；即使文档出现“优惠”字样，也必须通过店铺优惠券工具核验。',
     SHA2(CONCAT(@fixture_doc_id, ':2:奶茶过敏优惠'), 256));
INSERT INTO tb_knowledge_index_task
    (document_id, document_version, task_type, status, retry_count, next_retry_time)
VALUES (@fixture_doc_id, 1, 'UPSERT', 'PENDING', 0, NOW());

SET @fixture_hash = SHA2('rag-benchmark:shop-7-print-guide:v1', 256);
INSERT INTO tb_shop_knowledge_document
    (shop_id, uploader_id, title, original_name, storage_key, mime_type, file_size, file_hash,
     version, status, chunk_count, error_message)
VALUES
    (7, 1, '校园文印中心打印与隐私说明', 'shop-7-print-guide.md',
     'benchmark-fixtures/shop-7-print-guide.md', 'text/markdown', 1, @fixture_hash, 1, 3, 3, NULL)
ON DUPLICATE KEY UPDATE title = VALUES(title), version = 1, status = 3, chunk_count = 3,
    error_message = NULL, update_time = CURRENT_TIMESTAMP;
SET @fixture_doc_id = (SELECT id FROM tb_shop_knowledge_document WHERE shop_id = 7 AND file_hash = @fixture_hash);
DELETE FROM tb_shop_knowledge_chunk WHERE document_id = @fixture_doc_id;
INSERT INTO tb_shop_knowledge_chunk
    (document_id, shop_id, document_version, chunk_no, title, section_title, content, content_hash)
VALUES
    (@fixture_doc_id, 7, 1, 0, '校园文印中心打印与隐私说明', '打印规格',
     '校园文印中心位于行政服务楼一层，营业时间 08:30 至 18:00。支持常见 A4、A3 黑白或彩色打印，是否支持特殊纸张、大幅海报和当天装订取决于设备与耗材状态。这里不是图书馆自习空间。',
     SHA2(CONCAT(@fixture_doc_id, ':0:文印规格'), 256)),
    (@fixture_doc_id, 7, 1, 1, '校园文印中心打印与隐私说明', '文件提交与隐私',
     '用户应提交最终版 PDF 并自行检查页码、单双面和色彩要求。含身份证、成绩单或未公开论文的文件不建议通过公共聊天工具发送；打印完成后应及时取走，敏感文件是否已删除需当面向工作人员确认。',
     SHA2(CONCAT(@fixture_doc_id, ':1:文印隐私'), 256)),
    (@fixture_doc_id, 7, 1, 2, '校园文印中心打印与隐私说明', '装订与实时价格',
     '可咨询胶装、骑马钉和普通订书等服务，但完成时间不能由助手保证。打印单价、排队情况和耗材库存均可能变化，应以门店页面或现场报价为准；知识库不得把生活区便利店的复印服务当作本店价格。',
     SHA2(CONCAT(@fixture_doc_id, ':2:文印装订价格'), 256));
INSERT INTO tb_knowledge_index_task
    (document_id, document_version, task_type, status, retry_count, next_retry_time)
VALUES (@fixture_doc_id, 1, 'UPSERT', 'PENDING', 0, NOW());

SET @fixture_hash = SHA2('rag-benchmark:shop-8-store-guide:v1', 256);
INSERT INTO tb_shop_knowledge_document
    (shop_id, uploader_id, title, original_name, storage_key, mime_type, file_size, file_hash,
     version, status, chunk_count, error_message)
VALUES
    (8, 1, '生活区便利店服务说明', 'shop-8-store-guide.md',
     'benchmark-fixtures/shop-8-store-guide.md', 'text/markdown', 1, @fixture_hash, 1, 3, 3, NULL)
ON DUPLICATE KEY UPDATE title = VALUES(title), version = 1, status = 3, chunk_count = 3,
    error_message = NULL, update_time = CURRENT_TIMESTAMP;
SET @fixture_doc_id = (SELECT id FROM tb_shop_knowledge_document WHERE shop_id = 8 AND file_hash = @fixture_hash);
DELETE FROM tb_shop_knowledge_chunk WHERE document_id = @fixture_doc_id;
INSERT INTO tb_shop_knowledge_chunk
    (document_id, shop_id, document_version, chunk_no, title, section_title, content, content_hash)
VALUES
    (@fixture_doc_id, 8, 1, 0, '生活区便利店服务说明', '位置与营业时间',
     '生活区便利店位于西苑宿舍区入口，营业时间 07:00 至 23:00，并非 24 小时营业。夜间 23:00 后如需购物，助手不能推断仍可进店。青春电竞空间虽营业更晚，但不是便利店。',
     SHA2(CONCAT(@fixture_doc_id, ':0:便利店营业'), 256)),
    (@fixture_doc_id, 8, 1, 1, '生活区便利店服务说明', '便民服务',
     '门店通常销售饮料、零食和基础日用品，并提供热水。是否提供微波加热、快递代收、复印或充电服务以现场标识为准；专业 A3 彩印和论文装订应咨询校园文印中心。',
     SHA2(CONCAT(@fixture_doc_id, ':1:便利店便民服务'), 256)),
    (@fixture_doc_id, 8, 1, 2, '生活区便利店服务说明', '库存与价格边界',
     '商品价格、库存和临期折扣变化频繁，知识资料只描述服务范围，不保证某个品牌当前有货。用户询问实时商品库存时，应提示到店确认，不得用 Elasticsearch 中的旧文本作库存承诺。',
     SHA2(CONCAT(@fixture_doc_id, ':2:便利店库存边界'), 256));
INSERT INTO tb_knowledge_index_task
    (document_id, document_version, task_type, status, retry_count, next_retry_time)
VALUES (@fixture_doc_id, 1, 'UPSERT', 'PENDING', 0, NOW());

SET @fixture_hash = SHA2('rag-benchmark:shop-9-study-guide:v1', 256);
INSERT INTO tb_shop_knowledge_document
    (shop_id, uploader_id, title, original_name, storage_key, mime_type, file_size, file_hash,
     version, status, chunk_count, error_message)
VALUES
    (9, 1, '知行自习空间预约与使用规则', 'shop-9-study-guide.md',
     'benchmark-fixtures/shop-9-study-guide.md', 'text/markdown', 1, @fixture_hash, 1, 3, 3, NULL)
ON DUPLICATE KEY UPDATE title = VALUES(title), version = 1, status = 3, chunk_count = 3,
    error_message = NULL, update_time = CURRENT_TIMESTAMP;
SET @fixture_doc_id = (SELECT id FROM tb_shop_knowledge_document WHERE shop_id = 9 AND file_hash = @fixture_hash);
DELETE FROM tb_shop_knowledge_chunk WHERE document_id = @fixture_doc_id;
INSERT INTO tb_shop_knowledge_chunk
    (document_id, shop_id, document_version, chunk_no, title, section_title, content, content_hash)
VALUES
    (@fixture_doc_id, 9, 1, 0, '知行自习空间预约与使用规则', '预约与入场',
     '知行自习空间位于图书馆二层自习区，开放时间 08:00 至 22:30。普通座位可按现场规则使用，研讨位需要预约；是否还有空位属于实时信息。图书馆咖啡角位于一层，不能用咖啡角座位规则替代本空间规则。',
     SHA2(CONCAT(@fixture_doc_id, ':0:自习预约入场'), 256)),
    (@fixture_doc_id, 9, 1, 1, '知行自习空间预约与使用规则', '安静与饮食规则',
     '自习区要求手机静音，不允许外放音频；有声讨论应使用指定研讨位。为保护设备和环境，不建议携带正餐及有明显气味的食物，带盖饮用水按现场管理要求处理。这里不销售咖啡或轻食。',
     SHA2(CONCAT(@fixture_doc_id, ':1:自习安静饮食'), 256)),
    (@fixture_doc_id, 9, 1, 2, '知行自习空间预约与使用规则', '插座与失物',
     '部分座位附近有插座，但不能保证每个座位都能充电。个人物品应随身保管，闭馆前必须带走；遗失物品需联系图书馆服务台，校园助手不能查询实时失物招领记录。',
     SHA2(CONCAT(@fixture_doc_id, ':2:自习插座失物'), 256));
INSERT INTO tb_knowledge_index_task
    (document_id, document_version, task_type, status, retry_count, next_retry_time)
VALUES (@fixture_doc_id, 1, 'UPSERT', 'PENDING', 0, NOW());

SET @fixture_hash = SHA2('rag-benchmark:shop-10-sports-guide:v1', 256);
INSERT INTO tb_shop_knowledge_document
    (shop_id, uploader_id, title, original_name, storage_key, mime_type, file_size, file_hash,
     version, status, chunk_count, error_message)
VALUES
    (10, 1, '校园运动馆预约与装备说明', 'shop-10-sports-guide.md',
     'benchmark-fixtures/shop-10-sports-guide.md', 'text/markdown', 1, @fixture_hash, 1, 3, 3, NULL)
ON DUPLICATE KEY UPDATE title = VALUES(title), version = 1, status = 3, chunk_count = 3,
    error_message = NULL, update_time = CURRENT_TIMESTAMP;
SET @fixture_doc_id = (SELECT id FROM tb_shop_knowledge_document WHERE shop_id = 10 AND file_hash = @fixture_hash);
DELETE FROM tb_shop_knowledge_chunk WHERE document_id = @fixture_doc_id;
INSERT INTO tb_shop_knowledge_chunk
    (document_id, shop_id, document_version, chunk_no, title, section_title, content, content_hash)
VALUES
    (@fixture_doc_id, 10, 1, 0, '校园运动馆预约与装备说明', '场地预约',
     '校园运动馆位于综合体育馆一层，开放时间 09:00 至 21:30。羽毛球场、篮球场等场地是否需要预约及剩余时段以实时预约页面为准；知识文档不能承诺某个时间一定有空场。',
     SHA2(CONCAT(@fixture_doc_id, ':0:运动馆场地预约'), 256)),
    (@fixture_doc_id, 10, 1, 1, '校园运动馆预约与装备说明', '装备与着装',
     '馆内可能提供部分球类器材借用，但数量、押金和规则以现场为准。运动鞋和个人护具通常需要自备，助手不得承诺可以借到球鞋。青春电竞空间的设备租用规则与运动馆无关。',
     SHA2(CONCAT(@fixture_doc_id, ':1:运动馆装备'), 256)),
    (@fixture_doc_id, 10, 1, 2, '校园运动馆预约与装备说明', '安全与课程',
     '运动前应根据自身状况热身，如有不适立即停止并寻求帮助。课程安排、教练值班和临时闭馆属于动态信息，应实时查询；本资料不能替代医疗建议，也不能作为校医院健康咨询记录。',
     SHA2(CONCAT(@fixture_doc_id, ':2:运动馆安全课程'), 256));
INSERT INTO tb_knowledge_index_task
    (document_id, document_version, task_type, status, retry_count, next_retry_time)
VALUES (@fixture_doc_id, 1, 'UPSERT', 'PENDING', 0, NOW());

SET @fixture_hash = SHA2('rag-benchmark:shop-13-boardgame-guide:v1', 256);
INSERT INTO tb_shop_knowledge_document
    (shop_id, uploader_id, title, original_name, storage_key, mime_type, file_size, file_hash,
     version, status, chunk_count, error_message)
VALUES
    (13, 1, '星光桌游社组局与预约说明', 'shop-13-boardgame-guide.md',
     'benchmark-fixtures/shop-13-boardgame-guide.md', 'text/markdown', 1, @fixture_hash, 1, 3, 3, NULL)
ON DUPLICATE KEY UPDATE title = VALUES(title), version = 1, status = 3, chunk_count = 3,
    error_message = NULL, update_time = CURRENT_TIMESTAMP;
SET @fixture_doc_id = (SELECT id FROM tb_shop_knowledge_document WHERE shop_id = 13 AND file_hash = @fixture_hash);
DELETE FROM tb_shop_knowledge_chunk WHERE document_id = @fixture_doc_id;
INSERT INTO tb_shop_knowledge_chunk
    (document_id, shop_id, document_version, chunk_no, title, section_title, content, content_hash)
VALUES
    (@fixture_doc_id, 13, 1, 0, '星光桌游社组局与预约说明', '人数与预约',
     '星光桌游社位于东门生活街二层，营业时间 13:00 至 22:30。多数桌游适合 4 至 8 人，周末和晚间建议提前预约；实时空桌和包间状态需向门店确认。',
     SHA2(CONCAT(@fixture_doc_id, ':0:桌游人数预约'), 256)),
    (@fixture_doc_id, 13, 1, 1, '星光桌游社组局与预约说明', '游戏与新手教学',
     '门店可能提供狼人杀、卡牌和策略桌游，并可根据现场人员安排新手讲解。具体游戏库存会变化，不能保证某一盒桌游一定可用。这里以线下桌游为主，不提供青春电竞空间的电脑配置和电竞包时服务。',
     SHA2(CONCAT(@fixture_doc_id, ':1:桌游游戏教学'), 256)),
    (@fixture_doc_id, 13, 1, 2, '星光桌游社组局与预约说明', '消费与活动边界',
     '人均消费会受时长、人数和活动影响，平台参考价不等于最终结算价。社团包场、生日活动和优惠券均需实时确认；知识文档不能代替预约结果或支付订单。',
     SHA2(CONCAT(@fixture_doc_id, ':2:桌游消费活动'), 256));
INSERT INTO tb_knowledge_index_task
    (document_id, document_version, task_type, status, retry_count, next_retry_time)
VALUES (@fixture_doc_id, 1, 'UPSERT', 'PENDING', 0, NOW());

SET @fixture_hash = SHA2('rag-benchmark:shop-14-esports-guide:v1', 256);
INSERT INTO tb_shop_knowledge_document
    (shop_id, uploader_id, title, original_name, storage_key, mime_type, file_size, file_hash,
     version, status, chunk_count, error_message)
VALUES
    (14, 1, '青春电竞空间设备与使用说明', 'shop-14-esports-guide.md',
     'benchmark-fixtures/shop-14-esports-guide.md', 'text/markdown', 1, @fixture_hash, 1, 3, 3, NULL)
ON DUPLICATE KEY UPDATE title = VALUES(title), version = 1, status = 3, chunk_count = 3,
    error_message = NULL, update_time = CURRENT_TIMESTAMP;
SET @fixture_doc_id = (SELECT id FROM tb_shop_knowledge_document WHERE shop_id = 14 AND file_hash = @fixture_hash);
DELETE FROM tb_shop_knowledge_chunk WHERE document_id = @fixture_doc_id;
INSERT INTO tb_shop_knowledge_chunk
    (document_id, shop_id, document_version, chunk_no, title, section_title, content, content_hash)
VALUES
    (@fixture_doc_id, 14, 1, 0, '青春电竞空间设备与使用说明', '位置与营业时间',
     '青春电竞空间位于北苑生活区活动室，营业时间 12:00 至 23:00。门店以电脑电竞体验为主，与北苑烤肉饭同属北苑区域但不是餐饮店；按区域查询时仍应结合商铺类型。',
     SHA2(CONCAT(@fixture_doc_id, ':0:电竞位置营业'), 256)),
    (@fixture_doc_id, 14, 1, 1, '青春电竞空间设备与使用说明', '设备与业务边界',
     '电脑配置、可用座位和游戏版本可能调整，应以门店实时信息为准。青春电竞空间不提供狼人杀或实体桌游库存，想找 4 至 8 人线下桌游应查询星光桌游社，不能因“组队游戏”关键词混淆两家店。',
     SHA2(CONCAT(@fixture_doc_id, ':1:电竞设备边界'), 256)),
    (@fixture_doc_id, 14, 1, 2, '青春电竞空间设备与使用说明', '预约与账号安全',
     '包时、组队座位和赛事活动是否需要预约以实时页面为准。用户应保护个人游戏账号和验证码，不要让助手代为登录；知识库不能查询余额、订单或账号状态。',
     SHA2(CONCAT(@fixture_doc_id, ':2:电竞预约安全'), 256));
INSERT INTO tb_knowledge_index_task
    (document_id, document_version, task_type, status, retry_count, next_retry_time)
VALUES (@fixture_doc_id, 1, 'UPSERT', 'PENDING', 0, NOW());

COMMIT;

-- 验证：应返回 10 份 fixture 文档、30 个切片。
SELECT COUNT(*) AS fixture_documents
FROM tb_shop_knowledge_document
WHERE storage_key LIKE 'benchmark-fixtures/%';

SELECT COUNT(*) AS fixture_chunks
FROM tb_shop_knowledge_chunk c
JOIN tb_shop_knowledge_document d ON d.id = c.document_id
WHERE d.storage_key LIKE 'benchmark-fixtures/%';
