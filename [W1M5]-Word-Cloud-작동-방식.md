# Word Cloud 작동 방식

### 1. 텍스트 처리 및 빈도수 계산

- 가장 먼저 입력된 텍스트를 단어 단위로 분리(토큰화)한다.
- 정규식을 사용해 기본적으로 2글자 이상의 단어만 추출하며, stopwords(불용어) 목록에 있는 단어들은
  제거된다.
- 각 단어의 빈도수를 계산하여 {단어: 빈도수} 형태의 딕셔너리를 생성한다.
- 이 과정은 `WordCloud` 클래스의 `wordcloud/wordcloud.py`의 `process_text` 메서드에서 처리되고, 핵심 로직은 아래와 같다.

```python
# remove 's
words = [word[:-2] if word.lower().endswith("'s") else word
         for word in words]
# remove numbers
if not self.include_numbers:
    words = [word for word in words if not word.isdigit()]
# remove short words
if self.min_word_length:
    words = [word for word in words if len(word) >= self.min_word_length]

stopwords = set([i.lower() for i in self.stopwords])
if self.collocations:
    word_counts = unigrams_and_bigrams(words, stopwords, self.normalize_plurals, self.collocation_threshold)
else:
    # remove stopwords
    words = [word for word in words if word.lower() not in stopwords]
    word_counts, _ = process_tokens(words, self.normalize_plurals)
```

### 2. 단어 배치 및 충돌 검사

- 빈도수가 높은 단어부터 캔버스에 배치한다. 가장 빈번한 단어가 가장 크게, 중앙에 배치될 확률이 높다.
- 단어를 배치할 위치를 찾기 위해, 캔버스 중앙부터 시작하여 바깥쪽으로 점차 넓혀가는 나선형(spiral)
  경로를 따라 이동한다.
- 단어를 특정 위치에 놓기 전에, 해당 위치가 비어있는지 충돌 검사를 수행한다. 이 때
  `query_integral_image.pyx` 파일에 구현된 Integral Occupancy Map이라는 효율적인 자료구조를 사용하여
  특정 영역이 비어있는지를 매우 빠르게 계산한다. 이것이 wordcloud 라이브러리의 핵심 성능 최적화
  기술이다.
- 만약 단어를 현재 글자 크기로 배치할 공간을 찾지 못하면, 글자 크기를 줄여서 다시 배치를 시도한다.
- 이 로직은 `WordCloud` 클래스의 `generate_from_frequencies` 메서드 내의 while 루프에서 가장 잘
  나타난다.

```python
while True:
    if font_size < self.min_font_size:
        # font-size went too small
        break
    # try to find a position
    font = ImageFont.truetype(self.font_path, font_size)
    # transpose font optionally
    transposed_font = ImageFont.TransposedFont(
        font, orientation=orientation)
    # get size of resulting text
    box_size = draw.textbbox((0, 0), word, font=transposed_font, anchor="lt")
    # find possible places using integral image:
    result = occupancy.sample_position(box_size[3] + self.margin,
                                       box_size[2] + self.margin,
                                       random_state)
    if result is not None:
        # Found a place
        break
    # if we didn't find a place, make font smaller
    # but first try to rotate!
    if not tried_other_orientation and self.prefer_horizontal < 1:
        orientation = (Image.ROTATE_90 if orientation is None else
                       Image.ROTATE_90)
        tried_other_orientation = True
    else:
        font_size -= self.font_step
        orientation = None
```

### 3. 색상 적용

- 배치가 끝난 단어들에 색상을 적용한다.
- 기본적으로는 랜덤 색상을 적용하지만, color_func 파라미터를 통해 사용자가 직접 색상 함수를 지정할
  수 있다.
- 마스크(mask) 이미지를 사용한 경우, color_from_image.py의 ImageColorGenerator 클래스가 해당
  이미지의 특정 위치의 색상을 추출하여 단어에 적용한다.

### 4. 이미지 생성

- 모든 단어의 위치와 색상이 결정되면, Pillow (PIL) 라이브러리를 사용하여 최종 워드 클라우드 이미지를
  생성하고 반환한다. 이 과정은 `to_image` 메서드에서 처리된다.